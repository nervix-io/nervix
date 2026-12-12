//! Public observations of committed outward algorithms and retained TLS connections.
//!
//! Outside the layer order: scenario harness.
//! - **Owns.** A restricted independent peer and post-change application traffic.
//! - **Depends on.** Public listener URLs, real rustls handshakes and cluster commands.
//! - **Must not know.** Runtime policy publication, caches or connector internals.

use std::{
    fmt, io,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use anyhow::Context as _;
use cucumber::{given, then, when};
use nervix_primitives::{net::TcpStream, sync::StdArc, time::timeout};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, ServerName},
};
use rustls_pki_types::pem::PemObject as _;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
use tokio_rustls::{TlsConnector, client::TlsStream};

use super::ScenarioWorld;

const PEER_BUDGET: Duration = Duration::from_secs(10);

pub(super) struct RetainedConnection {
    stream: TlsStream<PeerTransport>,
    node: String,
    listener: RetainedListener,
}

#[derive(Clone, Copy)]
enum RetainedListener {
    Native,
    Console,
}

impl RetainedListener {
    fn alpn(self) -> &'static [u8] {
        match self {
            Self::Native => b"h2",
            Self::Console => b"http/1.1",
        }
    }
}

impl fmt::Display for RetainedListener {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Native => "native gRPC listener",
            Self::Console => "web console listener",
        })
    }
}

struct Listener {
    node: String,
    kind: RetainedListener,
    url: String,
    ca_pem: Vec<u8>,
}

/// Gives a connected peer one pending transport write without sleeping or changing the server.
#[derive(Debug)]
struct PeerTransport {
    tcp: TcpStream,
    defer_next_write: bool,
}

impl AsyncRead for PeerTransport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_read(cx, buffer)
    }
}

impl AsyncWrite for PeerTransport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if std::mem::take(&mut self.defer_next_write) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Pin::new(&mut self.tcp).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}

enum ProbeProgress {
    WritingRequest,
    FlushingRequest,
    AwaitingResponse,
    HttpStatusPrefix([u8; 12]),
    Http2FrameHeader {
        frame_type: u8,
        flags: u8,
        payload_bytes: usize,
    },
}

impl fmt::Display for ProbeProgress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WritingRequest => formatter.write_str("writing request, no response read"),
            Self::FlushingRequest => formatter.write_str("flushing TLS request, no response read"),
            Self::AwaitingResponse => formatter.write_str("waiting for the first response header"),
            Self::HttpStatusPrefix(prefix) => {
                write!(
                    formatter,
                    "last read HTTP status prefix {:?}",
                    String::from_utf8_lossy(prefix)
                )
            }
            Self::Http2FrameHeader {
                frame_type,
                flags,
                payload_bytes,
            } => write!(
                formatter,
                "last read HTTP/2 frame header (type {frame_type}, flags {flags:#04x}, \
                 {payload_bytes} payload bytes)"
            ),
        }
    }
}

fn restricted_client(alpn: &[u8], ca_pem: &[u8]) -> io::Result<ClientConfig> {
    let mut provider = nervix_crypto::tls::outward_tls_provider().rustls();
    provider
        .cipher_suites
        .retain(|suite| suite.suite() == rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256);
    provider
        .kx_groups
        .retain(|group| group.name() == rustls::NamedGroup::X25519);
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(ca_pem) {
        roots
            .add(certificate.map_err(io::Error::other)?)
            .map_err(io::Error::other)?;
    }
    let mut config = ClientConfig::builder_with_provider(StdArc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![alpn.to_vec()];
    Ok(config)
}

async fn connect(
    endpoint: &str,
    alpn: &[u8],
    ca_pem: &[u8],
) -> io::Result<Result<TlsStream<PeerTransport>, io::Error>> {
    let url = url::Url::parse(endpoint).map_err(io::Error::other)?;
    let host = url
        .host_str()
        .ok_or_else(|| io::Error::other("the fixture URL needs a host"))?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| io::Error::other("the fixture URL needs a port"))?;
    let address = SocketAddr::new(host.parse().map_err(io::Error::other)?, port);
    connect_at(address, host, alpn, ca_pem).await
}

async fn connect_at(
    address: SocketAddr,
    host: &str,
    alpn: &[u8],
    ca_pem: &[u8],
) -> io::Result<Result<TlsStream<PeerTransport>, io::Error>> {
    // A refused TCP connection or elapsed budget is a fixture failure, never a TLS-policy verdict.
    let tcp = timeout(PEER_BUDGET, TcpStream::connect(address))
        .await
        .map_err(io::Error::other)??;
    let name = ServerName::try_from(host.to_owned()).map_err(io::Error::other)?;
    let transport = PeerTransport {
        tcp,
        defer_next_write: false,
    };
    timeout(
        PEER_BUDGET,
        TlsConnector::from(StdArc::new(restricted_client(alpn, ca_pem)?)).connect(name, transport),
    )
    .await
    .map_err(io::Error::other)
}

fn listeners(world: &ScenarioWorld) -> io::Result<Vec<Listener>> {
    let mut listeners = Vec::new();
    for node in world.cluster().node_ids() {
        listeners.push(Listener {
            url: world.cluster().grpc_uri(&node)?,
            kind: RetainedListener::Native,
            ca_pem: super::common::cluster::dev_tls_ca_pem()?,
            node: node.clone(),
        });
        listeners.push(Listener {
            url: world.cluster().web_console_url(&node)?,
            kind: RetainedListener::Console,
            ca_pem: world.cluster().web_console_ca_pem(&node)?,
            node,
        });
    }
    Ok(listeners)
}

#[then("every native and console listener refuses the ChaCha20 and X25519 peer")]
async fn restricted_peer_is_refused(world: &mut ScenarioWorld) -> io::Result<()> {
    for listener in listeners(world)? {
        let error = connect(&listener.url, listener.kind.alpn(), &listener.ca_pem)
            .await?
            .expect_err("fips must refuse the restricted algorithms");
        let source = error
            .get_ref()
            .and_then(|source| source.downcast_ref::<rustls::Error>());
        assert!(
            matches!(
                source,
                Some(rustls::Error::AlertReceived(
                    rustls::AlertDescription::HandshakeFailure
                ))
            ),
            "{}: expected the TLS handshake-failure alert, got {error:?}",
            listener.url,
        );
    }
    Ok(())
}

#[then("every native and console listener accepts and retains the ChaCha20 and X25519 peer")]
async fn restricted_peer_is_accepted(world: &mut ScenarioWorld) -> io::Result<()> {
    assert!(world.outward_tls_retained.is_empty());
    for listener in listeners(world)? {
        let stream = connect(&listener.url, listener.kind.alpn(), &listener.ca_pem).await??;
        let session = stream.get_ref().1;
        assert_eq!(
            session.negotiated_cipher_suite().map(|suite| suite.suite()),
            Some(rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256)
        );
        assert_eq!(
            session
                .negotiated_key_exchange_group()
                .map(|group| group.name()),
            Some(rustls::NamedGroup::X25519)
        );
        world.outward_tls_retained.push(RetainedConnection {
            stream,
            node: listener.node,
            listener: listener.kind,
        });
    }
    Ok(())
}

#[when("the next transport write on each retained connection has to wait once")]
async fn retained_writes_wait(world: &mut ScenarioWorld) {
    assert!(!world.outward_tls_retained.is_empty());
    for connection in &mut world.outward_tls_retained {
        connection.stream.get_mut().0.defer_next_write = true;
    }
}

async fn post_change_traffic(
    connection: &mut RetainedConnection,
    progress: &mut ProbeProgress,
) -> io::Result<()> {
    let request: &[u8] = match connection.listener {
        RetainedListener::Console => b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        // An acknowledgement proves the server processed traffic sent after publication.
        // An already-buffered SETTINGS frame alone would not establish that property.
        RetainedListener::Native => b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00\x00\x00\x08\x06\x00\x00\x00\x00\x00policy!!",
    };
    connection.stream.write_all(request).await?;
    // A pending TCP write can leave the encrypted request in the TLS buffer.
    *progress = ProbeProgress::FlushingRequest;
    connection.stream.flush().await?;
    *progress = ProbeProgress::AwaitingResponse;
    if matches!(connection.listener, RetainedListener::Console) {
        let mut response = [0; 12];
        connection.stream.read_exact(&mut response).await?;
        *progress = ProbeProgress::HttpStatusPrefix(response);
        if !response.starts_with(b"HTTP/1.1 ") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected an HTTP/1.1 status line",
            ));
        }
        return Ok(());
    }
    for _ in 0..16 {
        let mut header = [0; 9];
        connection.stream.read_exact(&mut header).await?;
        let length =
            usize::from(header[0]) * 65536 + usize::from(header[1]) * 256 + usize::from(header[2]);
        *progress = ProbeProgress::Http2FrameHeader {
            frame_type: header[3],
            flags: header[4],
            payload_bytes: length,
        };
        if length > 65536 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "frame exceeds the probe's 65536-byte limit",
            ));
        }
        let mut payload = vec![0; length];
        connection.stream.read_exact(&mut payload).await?;
        if header[3] == 6 && header[4] & 1 == 1 {
            if payload != b"policy!!" {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PING acknowledgement has the wrong payload",
                ));
            }
            return Ok(());
        }
    }
    Err(io::Error::other(
        "no PING acknowledgement in the bounded frame prefix",
    ))
}

#[then("the retained restricted TLS connections still carry application traffic")]
async fn retained_connections_keep_working(world: &mut ScenarioWorld) {
    assert!(!world.outward_tls_retained.is_empty());
    for mut connection in world.outward_tls_retained.drain(..) {
        let mut progress = ProbeProgress::WritingRequest;
        let result = match timeout(
            PEER_BUDGET,
            post_change_traffic(&mut connection, &mut progress),
        )
        .await
        {
            Ok(result) => result,
            Err(error) => Err(io::Error::new(io::ErrorKind::TimedOut, error)),
        };
        let result = result.with_context(|| {
            format!(
                "{} {}: {progress}; TLS has bytes waiting to be sent: {}",
                connection.node,
                connection.listener,
                connection.stream.get_ref().1.wants_write(),
            )
        });
        if let Err(error) = result {
            panic!("{error:#}");
        }
    }
}

#[given(expr = "HTTPS receiver {string} offers only ChaCha20 and X25519")]
async fn restricted_receiver(world: &mut ScenarioWorld, name: String) {
    use super::common::http_receiver::{
        ClientCertificatePolicy, LengthPolicy, ReceiverProtocols, ReceiverTlsAlgorithms,
        ReceiverTlsOptions, ReceiverTransport,
    };
    let options = ReceiverTlsOptions {
        algorithms: ReceiverTlsAlgorithms::ChaCha20AndX25519,
        certificate_hosts: vec!["127.0.0.1".to_owned()],
        client_certificate: ClientCertificatePolicy::NotRequested,
        protocols: ReceiverProtocols::Http1,
    };
    super::start_http_receiver(
        world,
        name,
        ReceiverTransport::Tls(options),
        LengthPolicy::Lenient,
    )
    .await;
}

#[then(expr = "HTTPS receiver {string} records a TLS algorithm refusal")]
async fn receiver_refuses_policy(world: &mut ScenarioWorld, name: String) {
    use super::common::http_receiver::ReceiverFault;
    super::http_receiver(world, &name)
        .wait_for_fault(
            "no cipher suite or key-exchange group in common",
            |fault| {
                let ReceiverFault::TlsHandshake { source, .. } = fault else {
                    return false;
                };
                matches!(
                    source
                        .get_ref()
                        .and_then(|e| e.downcast_ref::<rustls::Error>()),
                    Some(rustls::Error::PeerIncompatible(
                        rustls::PeerIncompatible::NoCipherSuitesInCommon
                            | rustls::PeerIncompatible::NoKxGroupsInCommon
                    ))
                )
            },
            super::HTTP_RECEIVER_WAIT,
        )
        .await
        .expect("the restricted peer must reject the retained connector under fips");
}

#[then(
    expr = "every HTTPS listener for host {string} {word} the restricted peer trusting resource \
            directory {string}"
)]
async fn https_policy(
    world: &mut ScenarioWorld,
    host: String,
    verdict: String,
    bundle: String,
) -> io::Result<()> {
    let host = super::expand_placeholders(world, &host);
    let ca = super::resource_directory_ca_pem(world, &bundle);
    for node in world.cluster().node_ids() {
        let result = connect_at(
            world.cluster().https_address(&node)?,
            &host,
            b"http/1.1",
            ca.as_bytes(),
        )
        .await?;
        match verdict.as_str() {
            "accepts" => {
                let mut stream = result?;
                assert_eq!(
                    stream
                        .get_ref()
                        .1
                        .negotiated_cipher_suite()
                        .map(|s| s.suite()),
                    Some(rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256)
                );
                let request =
                    format!("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
                timeout(PEER_BUDGET, async {
                    stream.write_all(request.as_bytes()).await?;
                    stream.flush().await?;
                    let mut response = [0; 12];
                    stream.read_exact(&mut response).await?;
                    assert!(response.starts_with(b"HTTP/1.1 "));
                    Ok::<_, io::Error>(())
                })
                .await
                .map_err(io::Error::other)??;
            }
            "refuses" => {
                let error =
                    result.expect_err("the committed fips policy refuses the restricted peer");
                let cause = error
                    .get_ref()
                    .and_then(|e| e.downcast_ref::<rustls::Error>());
                assert!(
                    matches!(
                        cause,
                        Some(rustls::Error::AlertReceived(
                            rustls::AlertDescription::HandshakeFailure
                        ))
                    ),
                    "{node}: {error:?}"
                );
            }
            _ => panic!("the verdict is accepts or refuses"),
        }
    }
    Ok(())
}
