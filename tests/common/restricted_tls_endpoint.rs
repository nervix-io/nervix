//! A TLS endpoint a scenario stands in front of a plaintext dependency, which offers only
//! algorithms the default outward TLS policy excludes.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** One loopback listener, the authority and certificate it presents, its algorithm
//!   offer, the connections it carries to the dependency in plain text, how many handshakes it
//!   refused for lack of a common algorithm, and how many it completed.
//! - **Depends on.** Rustls's server side, rcgen, Tokio's I/O traits and the boundary's sockets,
//!   tasks, cancellation and watch channel.
//! - **Must not know.** Nervix, its TLS policy, or the protocol the connections carry.
//!
//! The endpoint is an independent peer: it builds its offer from the complete provider rather than
//! from the product's policy, so what it refuses is decided by the handshake alone. A client that
//! shares no algorithm with it gets a handshake-failure alert, and the endpoint counts the refusal
//! from its own typed failure, never from what the client reports.

use std::{io, net::SocketAddr, path::Path};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{CancellationToken, StdArc, watch},
    task::JoinHandle,
};
use nervix_recovery::Discarded as _;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
use rustls::{PeerIncompatible, ServerConfig};
use rustls_pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tempfile::TempDir;
use tokio::io::copy_bidirectional;
use tokio_rustls::TlsAcceptor;

/// The loopback address the endpoint listens on and its certificate names.
const ENDPOINT_HOST: &str = "127.0.0.1";

/// The name of the PEM file that holds the endpoint's certificate authority.
const CA_FILE: &str = "ca.pem";

/// What the endpoint did with the connections clients opened to it.
#[derive(Clone, Debug)]
struct Handshakes {
    /// Handshakes that ended because the client offered no algorithm of the endpoint's.
    refused: watch::Sender<u64>,
    /// Handshakes the endpoint completed, each carried to the dependency.
    completed: watch::Sender<u64>,
}

impl Handshakes {
    /// Records one more handshake in `outcome`.
    fn count(outcome: &watch::Sender<u64>) {
        outcome.send_modify(|count| {
            *count = count
                .checked_add(1)
                .assured("a scenario opens far fewer connections than a u64 counts");
        });
    }
}

/// A listener that terminates TLS in front of one plaintext dependency.
#[derive(Debug)]
pub(crate) struct RestrictedTlsEndpoint {
    local_addr: SocketAddr,
    handshakes: Handshakes,
    /// Cancelled to end every connection the endpoint carries, when the endpoint stops.
    connections: CancellationToken,
    listener: JoinHandle<()>,
    /// Holds the authority's certificate for a scenario that installs it on a node.
    files: TempDir,
}

impl RestrictedTlsEndpoint {
    /// Listens on a loopback port, offering only ChaCha20-Poly1305 and X25519, and carries every
    /// connection whose handshake completes to `target`.
    pub(crate) async fn start(target: SocketAddr) -> io::Result<Self> {
        let files = tempfile::tempdir()?;
        let acceptor = TlsAcceptor::from(StdArc::new(Self::server_config(files.path())?));
        let listener = TcpListener::bind(SocketAddr::new(
            ENDPOINT_HOST
                .parse()
                .assured("the endpoint's host is a literal address"),
            0,
        ))
        .await?;
        let local_addr = listener.local_addr()?;
        let (refused, _) = watch::channel(0_u64);
        let (completed, _) = watch::channel(0_u64);
        let handshakes = Handshakes { refused, completed };
        let connections = CancellationToken::new();
        let listener = nervix_primitives::task::spawn(Self::accept(
            listener,
            acceptor,
            target,
            handshakes.clone(),
            connections.clone(),
        ));
        Ok(Self {
            local_addr,
            handshakes,
            connections,
            listener,
            files,
        })
    }

    /// The server side of the endpoint, whose authority's certificate is written beneath
    /// `directory`.
    fn server_config(directory: &Path) -> io::Result<ServerConfig> {
        let authority_key = KeyPair::generate().map_err(io::Error::other)?;
        let mut authority = CertificateParams::new(Vec::new()).map_err(io::Error::other)?;
        authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        authority
            .distinguished_name
            .push(DnType::CommonName, "nervix restricted tls endpoint ca");
        let authority = authority
            .self_signed(&authority_key)
            .map_err(io::Error::other)?;
        std::fs::write(directory.join(CA_FILE), authority.pem())?;

        let server_key = KeyPair::generate().map_err(io::Error::other)?;
        let server = CertificateParams::new(vec![ENDPOINT_HOST.to_string()])
            .map_err(io::Error::other)?
            .signed_by(&server_key, &authority, &authority_key)
            .map_err(io::Error::other)?;

        let mut provider = nervix_crypto::tls::outward_tls_provider().rustls();
        provider
            .cipher_suites
            .retain(|suite| suite.suite() == rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256);
        provider
            .kx_groups
            .retain(|group| group.name() == rustls::NamedGroup::X25519);
        ServerConfig::builder_with_provider(StdArc::new(provider))
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_no_client_auth()
            .with_single_cert(
                vec![server.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(server_key.serialize_der())),
            )
            .map_err(io::Error::other)
    }

    async fn accept(
        listener: TcpListener,
        acceptor: TlsAcceptor,
        target: SocketAddr,
        handshakes: Handshakes,
        connections: CancellationToken,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok((downstream, _)) = listener.accept().await else {
                return;
            };
            let serving = Self::serve(downstream, acceptor.clone(), target, handshakes.clone());
            let stopping = connections.clone();
            nervix_primitives::task::spawn(async move {
                nervix_primitives::select! {
                    _ = stopping.cancelled() => {}
                    () = serving => {}
                }
            });
        }
    }

    /// Completes one handshake and carries its connection until either side closes it. A handshake
    /// that fails for another reason than the algorithms, such as a client that does not trust the
    /// authority, counts as neither outcome.
    async fn serve(
        downstream: TcpStream,
        acceptor: TlsAcceptor,
        target: SocketAddr,
        handshakes: Handshakes,
    ) {
        let mut secured = match acceptor.accept(downstream).await {
            Ok(secured) => secured,
            Err(error) => {
                if Self::offers_no_common_algorithm(&error) {
                    Handshakes::count(&handshakes.refused);
                }
                return;
            }
        };
        Handshakes::count(&handshakes.completed);
        let Ok(mut upstream) = TcpStream::connect(target).await else {
            return;
        };
        copy_bidirectional(&mut secured, &mut upstream)
            .await
            .discarded("either side may close a carried connection at any time");
    }

    /// Whether the handshake ended because the two sides share no cipher suite or no key-exchange
    /// group.
    fn offers_no_common_algorithm(error: &io::Error) -> bool {
        let Some(cause) = error.get_ref() else {
            return false;
        };
        matches!(
            cause.downcast_ref::<rustls::Error>(),
            Some(rustls::Error::PeerIncompatible(
                PeerIncompatible::NoCipherSuitesInCommon | PeerIncompatible::NoKxGroupsInCommon
            ))
        )
    }

    /// The host clients dial, which the endpoint's certificate names.
    pub(crate) fn host(&self) -> &'static str {
        ENDPOINT_HOST
    }

    /// The loopback port clients connect to.
    pub(crate) fn local_port(&self) -> u16 {
        self.local_addr.port()
    }

    /// The directory that holds the endpoint's authority, as [`Self::ca_file_name`].
    pub(crate) fn files(&self) -> &Path {
        self.files.path()
    }

    /// The name of the file that holds the endpoint's certificate authority.
    pub(crate) fn ca_file_name() -> &'static str {
        CA_FILE
    }

    /// Waits until the endpoint has refused a handshake for lack of a common algorithm at least
    /// `count` times.
    pub(crate) async fn refused_at_least(&self, count: u64) {
        let mut refused = self.handshakes.refused.subscribe();
        refused
            .wait_for(|refused| *refused >= count)
            .await
            .assured("the endpoint holds the sender of its refusals");
    }

    /// How many handshakes the endpoint has completed.
    pub(crate) fn completed(&self) -> u64 {
        *self.handshakes.completed.borrow()
    }
}

impl Drop for RestrictedTlsEndpoint {
    fn drop(&mut self) {
        self.listener.abort();
        self.connections.cancel();
    }
}
