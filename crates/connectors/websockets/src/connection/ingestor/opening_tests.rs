//! What opening a connection reports of the attempts that failed, against real servers.
//!
//! Layer: test harness.
//! - **Owns.** Servers that refuse an upgrade, fail TLS or end a connection, and the failure an
//!   opening against them ends with.
//! - **Depends on.** The ingestor's fixture, the connector contract, rustls and a local TLS peer.
//! - **Must not know.** Registry, graph or host synchronization internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test boundary declared above")
)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use error_stack::FrameKind;
use futures_util::future::join_all;
use nervix_connector::{DeadlineElapsed, OutwardTlsPolicy};
use nervix_primitives::{
    net::TcpListener,
    sync::StdArc,
    task::{AbortOnDropHandle, consume_budget, spawn},
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::AsyncReadExt as _;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::{Error as WebsocketError, error::TlsError, http::StatusCode};

use super::{
    opening::{AttemptFailure, TlsFailure},
    tests::{DnsFixture, endpoint},
    *,
};

/// The name the fixture's certificates carry and its DNS answers.
const SERVER_NAME: &str = "websocket.nervix.test";

/// A server that answers every upgrade of one listener with `status`.
struct RefusingServer {
    _accepting: AbortOnDropHandle<()>,
}

impl RefusingServer {
    fn start(listener: TcpListener, status: StatusCode) -> Self {
        let accepting = spawn(async move {
            loop {
                consume_budget().await;
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                #[expect(
                    clippy::result_large_err,
                    reason = "tungstenite requires an unboxed HTTP rejection response in its \
                              handshake callback"
                )]
                let refuse = |_: &tokio_tungstenite::tungstenite::handshake::server::Request,
                              _: tokio_tungstenite::tungstenite::handshake::server::Response| {
                    let mut answer =
                        tokio_tungstenite::tungstenite::handshake::server::ErrorResponse::new(
                            Some("no".to_string()),
                        );
                    *answer.status_mut() = status;
                    Err(answer)
                };
                let refused = tokio_tungstenite::accept_hdr_async(stream, refuse).await;
                drop(refused);
            }
        });
        Self {
            _accepting: AbortOnDropHandle::new(accepting),
        }
    }
}

/// Opens an ingestor of `config` on a node whose resolver is the fixture's, and returns the failure
/// of the opening. Every connection of it was refused.
async fn opening_failure(
    fixture: &DnsFixture,
    config: Vec<ClientConfigEntry>,
) -> Report<IngestorError> {
    let plan = WebsocketsConnectionIngestorPlan::new(config, WebsocketsUpgradeHeaders::default())
        .assured("the client's configuration is valid");
    let host = fixture.host();
    let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
        .await
        .assured("the ingestor opens");
    let failure = timeout(Duration::from_secs(30), ingestor.resume(&host))
        .await
        .assured("the opening ends within its deadlines")
        .err()
        .assured("no address accepts the connection");
    assert!(
        ingestor.needs_resume(),
        "a failed opening installs no connection"
    );
    failure
}

/// The attempt whose failure `report` says the opening ended with: the one that is a context of it,
/// where the other attempts are only attached.
fn decisive(report: &Report<IngestorError>) -> &AttemptFailure {
    report
        .frames()
        .filter(|frame| matches!(frame.kind(), FrameKind::Context(_)))
        .find_map(|frame| frame.downcast_ref::<AttemptFailure>())
        .assured("a failed opening keeps the typed failure of the attempt that ended it")
}

fn setup() -> IngestorError {
    IngestorError::Misconfigured {
        connector: WEBSOCKETS.keyword(),
    }
}

fn unopened() -> IngestorError {
    IngestorError::Resume {
        connector: WEBSOCKETS.keyword(),
    }
}

#[nervix_primitives::test]
async fn a_refused_upgrade_names_its_status_and_address_and_is_the_setups_only_for_401_and_403() {
    let fixture = DnsFixture::start().await;
    for (status, expected) in [
        (400, unopened()),
        (401, setup()),
        (403, setup()),
        (404, unopened()),
        (426, unopened()),
        (429, unopened()),
        (500, unopened()),
        (503, unopened()),
    ] {
        let status = StatusCode::from_u16(status).assured("the case is an HTTP status");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        let _server = RefusingServer::start(listener, status);
        let failure = opening_failure(&fixture, endpoint(format!("ws://{address}/socket"))).await;
        assert_eq!(*failure.current_context(), expected, "{status}");
        let AttemptFailure::RefusedUpgrade {
            address: refused_at,
            status: refused_with,
        } = decisive(&failure)
        else {
            panic!("{status}: {failure:?}");
        };
        assert_eq!((*refused_at, *refused_with), (address, status));
        assert_eq!(
            decisive(&failure).to_string(),
            format!(
                "the WebSocket endpoint at {address} refused the upgrade with HTTP status {status}"
            )
        );
    }
}

/// Whatever the order, a server that refuses the client's access decides the opening, even where
/// another address is unreachable or runs out of the deadline.
#[nervix_primitives::test]
async fn an_answer_an_operator_repairs_decides_an_opening_whatever_its_other_addresses_met() {
    let refusing = IpAddr::V4(Ipv4Addr::new(127, 0, 9, 1));
    let unreachable = IpAddr::V4(Ipv4Addr::new(127, 0, 9, 2));
    let silent = IpAddr::V4(Ipv4Addr::new(127, 0, 9, 3));
    let listener = TcpListener::bind(SocketAddr::new(refusing, 0))
        .await
        .assured("a loopback TCP port is available");
    let port = listener
        .local_addr()
        .assured("the listener is bound")
        .port();
    let _server = RefusingServer::start(listener, StatusCode::FORBIDDEN);
    // Accepts connections and answers nothing.
    let silence = TcpListener::bind(SocketAddr::new(silent, port))
        .await
        .assured("the same port is available on another loopback address");
    let held = spawn(async move {
        let mut connections = Vec::new();
        loop {
            consume_budget().await;
            let Ok((connection, _)) = silence.accept().await else {
                return;
            };
            connections.push(connection);
        }
    });
    let _held = AbortOnDropHandle::new(held);

    let mut openings = Vec::new();
    for (addresses, described) in [
        (vec![refusing, unreachable], "refused, then unreachable"),
        (vec![unreachable, refusing], "unreachable, then refused"),
        (vec![silent, refusing], "silent, then refused"),
        (vec![refusing, silent], "refused, then silent"),
    ] {
        openings.push(async move {
            // The resolver keeps an answer for its time to live, so each order has its own.
            let fixture = DnsFixture::start().await;
            fixture.answer(addresses);
            let mut config = endpoint(format!("ws://{SERVER_NAME}:{port}/socket"));
            // A silent address takes its whole share, and the refusing one needs a part of its own.
            config.push(ClientConfigEntry {
                key: "connect_timeout_ms".to_string(),
                value: "6000".to_string(),
            });
            (described, opening_failure(&fixture, config).await)
        });
    }
    for (described, failure) in join_all(openings).await {
        assert_eq!(*failure.current_context(), setup(), "{described}");
        assert!(
            matches!(
                decisive(&failure),
                AttemptFailure::RefusedUpgrade {
                    status: StatusCode::FORBIDDEN,
                    ..
                }
            ),
            "{described}: {failure:?}"
        );
    }
}

/// With no answer the operator repairs, the last attempt says why the opening failed, and the
/// deadline does where the attempts ran out of it.
#[nervix_primitives::test]
async fn an_opening_without_such_an_answer_ends_with_its_last_attempt_or_its_deadline() {
    let unreachable = IpAddr::V4(Ipv4Addr::new(127, 0, 9, 4));
    let refusing = IpAddr::V4(Ipv4Addr::new(127, 0, 9, 5));
    let fixture = DnsFixture::start().await;
    let listener = TcpListener::bind(SocketAddr::new(refusing, 0))
        .await
        .assured("a loopback TCP port is available");
    let port = listener
        .local_addr()
        .assured("the listener is bound")
        .port();
    let _server = RefusingServer::start(listener, StatusCode::SERVICE_UNAVAILABLE);
    fixture.answer(vec![unreachable, refusing]);
    let failure = opening_failure(
        &fixture,
        endpoint(format!("ws://{SERVER_NAME}:{port}/socket")),
    )
    .await;
    assert_eq!(*failure.current_context(), unopened());
    assert!(
        matches!(
            decisive(&failure),
            AttemptFailure::RefusedUpgrade {
                status: StatusCode::SERVICE_UNAVAILABLE,
                ..
            }
        ),
        "{failure:?}"
    );
    // The first attempt stays attached.
    assert!(
        format!("{failure:?}").contains("127.0.9.4"),
        "the attempt that failed first stays attached: {failure:?}"
    );

    // The resolver keeps the first answer for its time to live, so this opening has its own.
    let fixture = DnsFixture::start().await;
    fixture.answer(vec![unreachable]);
    let refused = opening_failure(
        &fixture,
        endpoint(format!("ws://{SERVER_NAME}:{port}/socket")),
    )
    .await;
    assert_eq!(*refused.current_context(), unopened());
    assert!(
        matches!(decisive(&refused), AttemptFailure::Transport { .. }),
        "{refused:?}"
    );
}

/// A silent server runs out of `connect_timeout_ms`: the deadline names it, and no attempt does.
#[nervix_primitives::test]
async fn an_opening_that_runs_out_of_its_deadline_keeps_it_as_its_cause() {
    let fixture = DnsFixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("a loopback TCP port is available");
    let address = listener.local_addr().assured("the listener is bound");
    let held = spawn(async move {
        let Ok((connection, _)) = listener.accept().await else {
            return;
        };
        std::future::pending::<()>().await;
        drop(connection);
    });
    let _held = AbortOnDropHandle::new(held);
    let mut config = endpoint(format!("ws://{address}/socket"));
    config.push(ClientConfigEntry {
        key: "connect_timeout_ms".to_string(),
        value: "200".to_string(),
    });
    let failure = opening_failure(&fixture, config).await;
    assert_eq!(*failure.current_context(), unopened());
    let elapsed = failure
        .downcast_ref::<DeadlineElapsed>()
        .assured("the elapsed deadline is the cause");
    assert_eq!(elapsed.bound, Duration::from_millis(200));
}

/// A connection attempt ends as soon as one address accepts it, whatever an earlier one refused.
#[nervix_primitives::test]
async fn an_address_that_accepts_ends_an_opening_an_earlier_address_refused() {
    let refusing = IpAddr::V4(Ipv4Addr::new(127, 0, 9, 6));
    let accepting = IpAddr::V4(Ipv4Addr::new(127, 0, 9, 7));
    let fixture = DnsFixture::start().await;
    let listener = TcpListener::bind(SocketAddr::new(refusing, 0))
        .await
        .assured("a loopback TCP port is available");
    let port = listener
        .local_addr()
        .assured("the listener is bound")
        .port();
    let _server = RefusingServer::start(listener, StatusCode::FORBIDDEN);
    let accepting_listener = TcpListener::bind(SocketAddr::new(accepting, port))
        .await
        .assured("the same port is available on another loopback address");
    fixture.answer(vec![refusing, accepting]);
    let plan = WebsocketsConnectionIngestorPlan::new(
        endpoint(format!("ws://{SERVER_NAME}:{port}/socket")),
        WebsocketsUpgradeHeaders::default(),
    )
    .assured("the endpoint is valid");
    let host = fixture.host();
    let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
        .await
        .assured("the ingestor opens");
    let server = async {
        let (stream, _) = accepting_listener
            .accept()
            .await
            .assured("the second address is dialled");
        tokio_tungstenite::accept_async(stream)
            .await
            .assured("the upgrade succeeds")
    };
    let (resumed, _peer) = tokio::join!(ingestor.resume(&host), server);
    assert!(matches!(
        resumed.assured("the second address accepts the connection"),
        IngestorResume::Ready
    ));
}

/// A TLS listener with the certificate `identity` holds, for the fixture's server name.
struct TlsPeer {
    port: u16,
    _accepting: AbortOnDropHandle<()>,
}

/// The certificate of one server and the authority that signed it.
struct ServerIdentity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    authority: CertificateDer<'static>,
    authority_pem: String,
}

impl ServerIdentity {
    fn generate() -> Self {
        let authority_key = KeyPair::generate().assured("the fixture generates a key");
        let mut authority =
            CertificateParams::new(Vec::new()).assured("the authority names no host");
        authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let authority = authority
            .self_signed(&authority_key)
            .assured("the fixture's authority signs itself");
        let key = KeyPair::generate().assured("the fixture generates a key");
        let certificate = CertificateParams::new(vec![SERVER_NAME.to_string()])
            .assured("the fixture's name is a DNS name")
            .signed_by(&key, &authority, &authority_key)
            .assured("the fixture's authority signs the server's certificate");
        Self {
            chain: vec![certificate.der().clone()],
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            authority: authority.der().clone(),
            authority_pem: authority.pem(),
        }
    }
}

impl TlsPeer {
    /// A peer that asks for a client certificate that chains to `client_authority` where it is set,
    /// and accepts every client otherwise.
    async fn start(
        identity: ServerIdentity,
        client_authority: Option<CertificateDer<'static>>,
    ) -> Self {
        let provider = OutwardTlsPolicy::default().provider();
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .assured("the provider supports TLS");
        let builder = match client_authority {
            Some(authority) => {
                let mut roots = RootCertStore::empty();
                roots
                    .add(authority)
                    .assured("the fixture's authority is a trust anchor");
                let verifier =
                    WebPkiClientVerifier::builder_with_provider(StdArc::new(roots), provider)
                        .build()
                        .assured("the verifier has a trust anchor");
                builder.with_client_cert_verifier(verifier)
            }
            None => builder.with_no_client_auth(),
        };
        let config = builder
            .with_single_cert(identity.chain, identity.key)
            .assured("the fixture's key matches its certificate");
        let acceptor = TlsAcceptor::from(StdArc::new(config));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback TCP port is available");
        let port = listener
            .local_addr()
            .assured("the listener is bound")
            .port();
        let accepting = spawn(async move {
            let mut held = Vec::new();
            loop {
                consume_budget().await;
                let Ok((connection, _)) = listener.accept().await else {
                    return;
                };
                // A refused client ends its handshake, and an accepted one is held open.
                if let Ok(secured) = acceptor.accept(connection).await {
                    held.push(secured);
                }
            }
        });
        Self {
            port,
            _accepting: AbortOnDropHandle::new(accepting),
        }
    }

    /// The configuration of a client that reaches this peer by its name over TLS.
    fn client(&self) -> Vec<ClientConfigEntry> {
        endpoint(format!("wss://{SERVER_NAME}:{}/socket", self.port))
    }
}

/// A server that answers every connection of one listener with these bytes, then ends it.
fn answering_bytes(listener: TcpListener, answer: &'static [u8]) -> AbortOnDropHandle<()> {
    use tokio::io::AsyncWriteExt as _;

    AbortOnDropHandle::new(spawn(async move {
        loop {
            consume_budget().await;
            let Ok((mut connection, _)) = listener.accept().await else {
                return;
            };
            // What the client sent is read first, so closing the connection does not reset it. A
            // client's first TLS record or its upgrade request fits a whole TLS record.
            let mut sent = vec![0_u8; 16 * 1024];
            if connection.read(&mut sent).await.is_err() {
                continue;
            }
            if connection.write_all(answer).await.is_err() {
                continue;
            }
            drop(connection);
        }
    }))
}

#[nervix_primitives::test]
async fn a_certificate_the_client_does_not_trust_is_a_tls_misconfiguration_with_its_cause() {
    let fixture = DnsFixture::start().await;
    let identity = ServerIdentity::generate();
    let peer = TlsPeer::start(identity, None).await;
    fixture.answer(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let failure = opening_failure(&fixture, peer.client()).await;
    assert_eq!(*failure.current_context(), setup());
    let AttemptFailure::Tls {
        address,
        failure: tls,
    } = decisive(&failure)
    else {
        panic!("{failure:?}");
    };
    assert_eq!(address.port(), peer.port);
    assert!(
        matches!(
            tls,
            TlsFailure::Handshake(rustls::Error::InvalidCertificate(
                rustls::CertificateError::UnknownIssuer
            ))
        ),
        "{tls:?}"
    );
    assert_eq!(
        decisive(&failure).to_string(),
        format!(
            "TLS with the WebSocket endpoint at 127.0.0.1:{} failed: invalid peer certificate: \
             UnknownIssuer",
            peer.port
        )
    );
}

/// A client that presents no certificate to a server that asks for one is refused by an alert,
/// which TLS 1.3 delivers only after the client's handshake ended.
#[nervix_primitives::test]
async fn a_client_identity_the_server_refuses_is_a_tls_misconfiguration() {
    let fixture = DnsFixture::start().await;
    let identity = ServerIdentity::generate();
    let authority = identity.authority.clone();
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let ca_file = directory.path().join("ca.pem");
    std::fs::write(&ca_file, &identity.authority_pem).assured("the fixture CA file can be written");
    let peer = TlsPeer::start(identity, Some(authority)).await;
    fixture.answer(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let mut config = peer.client();
    config.push(ClientConfigEntry {
        key: "tls_ca_file".to_string(),
        value: ca_file.display().to_string(),
    });
    let failure = opening_failure(&fixture, config).await;
    assert_eq!(*failure.current_context(), setup());
    assert!(
        matches!(
            decisive(&failure),
            AttemptFailure::Tls {
                failure: TlsFailure::Handshake(rustls::Error::AlertReceived(_)),
                ..
            }
        ),
        "{failure:?}"
    );
}

/// A server that speaks no TLS on the port of a `wss` endpoint answers bytes no TLS record begins
/// with.
#[nervix_primitives::test]
async fn a_server_that_speaks_no_tls_is_a_tls_misconfiguration() {
    let fixture = DnsFixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("a loopback TCP port is available");
    let address = listener.local_addr().assured("the listener is bound");
    let _server = answering_bytes(
        listener,
        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n",
    );
    let failure = opening_failure(&fixture, endpoint(format!("wss://{address}/socket"))).await;
    assert_eq!(*failure.current_context(), setup());
    assert!(
        matches!(
            decisive(&failure),
            AttemptFailure::Tls {
                failure: TlsFailure::Handshake(rustls::Error::InvalidMessage(_)),
                ..
            }
        ),
        "{failure:?}"
    );
}

/// A connection the server ends while the handshake runs says nothing about the setup.
#[nervix_primitives::test]
async fn a_connection_that_ends_during_the_tls_handshake_is_a_network_failure() {
    let fixture = DnsFixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("a loopback TCP port is available");
    let address = listener.local_addr().assured("the listener is bound");
    let _server = answering_bytes(listener, b"");
    let failure = opening_failure(&fixture, endpoint(format!("wss://{address}/socket"))).await;
    assert_eq!(*failure.current_context(), unopened());
    assert!(
        matches!(decisive(&failure), AttemptFailure::Transport { .. }),
        "{failure:?}"
    );
}

/// What the driver reports of TLS itself, beside the I/O error of a handshake, is a failure of TLS
/// too.
#[test]
fn a_tls_error_of_the_driver_is_a_tls_misconfiguration_with_its_cause() {
    let address = SocketAddr::from(([127, 0, 0, 1], 443));
    for (error, cause) in [
        (
            TlsError::InvalidDnsName,
            "the endpoint's host is no name a certificate can carry",
        ),
        (
            TlsError::Rustls(rustls::Error::AlertReceived(
                rustls::AlertDescription::AccessDenied,
            )),
            "received fatal alert: AccessDenied",
        ),
    ] {
        let mut attempts = FailedAttempts::default();
        attempts.push(AttemptFailure::of(address, WebsocketError::Tls(error)));
        let failure = attempts.into_report(None);
        assert_eq!(*failure.current_context(), setup(), "{cause}");
        assert_eq!(
            decisive(&failure).to_string(),
            format!("TLS with the WebSocket endpoint at {address} failed: {cause}")
        );
    }
}

/// A server that answers the upgrade with neither an upgrade nor a refusal breaks the protocol,
/// which says nothing about the setup.
#[nervix_primitives::test]
async fn an_answer_that_is_no_upgrade_is_a_failure_of_the_connection() {
    let fixture = DnsFixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("a loopback TCP port is available");
    let address = listener.local_addr().assured("the listener is bound");
    let _server = answering_bytes(listener, b"HTTP/1.1 101 Switching Protocols\r\n\r\n");
    let failure = opening_failure(&fixture, endpoint(format!("ws://{address}/socket"))).await;
    assert_eq!(*failure.current_context(), unopened());
    let AttemptFailure::Transport {
        address: attempted,
        failure: cause,
    } = decisive(&failure)
    else {
        panic!("{failure:?}");
    };
    assert_eq!(*attempted, address);
    assert!(matches!(**cause, WebsocketError::Protocol(_)), "{cause:?}");
}

/// An opening that tried no address and still had time keeps no cause but its own.
#[test]
fn an_opening_without_an_attempt_is_a_resume_failure_alone() {
    let failure = FailedAttempts::default().into_report(None);
    assert_eq!(*failure.current_context(), unopened());
    let contexts = failure
        .frames()
        .filter(|frame| matches!(frame.kind(), FrameKind::Context(_)))
        .count();
    assert_eq!(contexts, 1, "{failure:?}");
}

/// An address that refuses its connection says nothing about the setup either.
#[nervix_primitives::test]
async fn a_refused_connection_is_a_network_failure_with_its_address() {
    let fixture = DnsFixture::start().await;
    let failure = opening_failure(&fixture, endpoint("ws://127.0.0.1:1/socket".to_string())).await;
    assert_eq!(*failure.current_context(), unopened());
    let AttemptFailure::Transport { address, .. } = decisive(&failure) else {
        panic!("{failure:?}");
    };
    assert_eq!(*address, SocketAddr::from(([127, 0, 0, 1], 1)));
}
