//! How every connection of one Redis client reaches its server.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the server a client's entries name: its address, the settings Redis is set
//!   up with, its TLS and the `connect_timeout_ms` that bounds opening a connection. Opening one
//!   connection to it: the name's lookup, the address attempts, in turn or all at once as the
//!   caller asks, and TLS. Why a client or one of its connections could not be opened.
//! - **Depends on.** The declared connector name and configuration entries, the connector
//!   contract's deadlines and replacement-CA TLS, the node's resolver, executor and outward TLS,
//!   the Redis driver's address parser and settings, `tokio-rustls`, `error-stack`, `futures-util`,
//!   Tokio's I/O traits and the primitives boundary's sockets and timers.
//! - **Must not know.** Subscriptions, command connections, the pool that keeps them, the host, or
//!   what Redis's protocol carries on a connection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "receives the client's resolved configuration entries")
)]

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(crate) mod tests;

use std::{io, net::SocketAddr, path::PathBuf};

use error_stack::{Report, ResultExt as _};
use futures_util::future::select_ok;
use meticulous::OptionExt as _;
use nervix_connector::{
    ClientConfigReader, ConfiguredDeadline, HostTrustReading, OutwardTlsPolicy, ReplacementCaTls,
};
use nervix_connector_redis_declarations::{ADDR, RedisDeclarations};
use nervix_dns::{DnsLookupFailure, DnsResolver, LookupShare, OperationBudget};
use nervix_execution::Executor;
use nervix_models::{ClientConfigEntry, ConnectorKind};
use nervix_primitives::{net::TcpStream, task::consume_budget, time::timeout};
use redis::{ConnectionAddr, ConnectionInfo, IntoConnectionInfo as _, RedisConnectionInfo};
use rustls_pki_types::ServerName;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::TlsConnector;

/// Why a Redis client or one of its connections could not be opened.
#[derive(Debug, Error)]
pub enum RedisClientError {
    #[error("missing {connector} client config key '{key}'", connector = ConnectorKind::Redis)]
    MissingConfig { key: &'static str },
    /// The driver does not read the client's `addr`, as its cause beneath says.
    #[error("invalid {connector} client addr", connector = ConnectorKind::Redis)]
    InvalidAddress,
    /// The client's `connect_timeout_ms` breaks the deadline rule, which the cause beneath names.
    #[error("invalid {connector} client connect_timeout_ms", connector = ConnectorKind::Redis)]
    InvalidConnectTimeout,
    /// The client's TLS files, or the host's trust store, gave no TLS configuration; the cause
    /// beneath names what they lack.
    #[error("failed to prepare the TLS of the {connector} client", connector = ConnectorKind::Redis)]
    Tls,
    /// The address asks the driver to confirm nothing of the server's certificate, with its
    /// `#insecure` fragment.
    #[error("{connector} TLS without certificate verification is not supported", connector = ConnectorKind::Redis)]
    UnverifiedTls,
    #[error("unsupported {connector} connection address", connector = ConnectorKind::Redis)]
    UnsupportedAddress,
    #[error("resolving {connector} host '{host}' failed: {failure}", connector = ConnectorKind::Redis)]
    Resolve {
        host: String,
        failure: DnsLookupFailure,
    },
    /// The configured host is no name a certificate can carry.
    #[error("{connector} host '{host}' cannot be verified by a certificate", connector = ConnectorKind::Redis)]
    InvalidServerName { host: String },
    /// The server accepted no connection; the cause beneath is the last attempt that failed.
    #[error("no connection to the {connector} server could be opened", connector = ConnectorKind::Redis)]
    Connect,
    /// The connection ran out of the client's `connect_timeout_ms`; the cause beneath names the
    /// step that did not finish and the bound.
    #[error("the {connector} connection was not established", connector = ConnectorKind::Redis)]
    NotEstablished,
}

/// Why one attempt to reach the server failed.
#[derive(Debug, Error)]
pub enum RedisAttemptError {
    /// The address accepted no connection, or the TLS handshake on it failed.
    #[error("failed to connect to {connector} at {address}: {failure}", connector = ConnectorKind::Redis)]
    Address {
        address: SocketAddr,
        failure: io::Error,
    },
    #[error("failed to connect to the {connector} socket '{}': {failure}", .path.display(), connector = ConnectorKind::Redis)]
    Socket { path: PathBuf, failure: io::Error },
}

/// What carries Redis's protocol to the server, whichever transport reaches it.
pub(crate) trait RedisTransport: AsyncRead + AsyncWrite {}
impl<T: AsyncRead + AsyncWrite> RedisTransport for T {}

/// One open connection to the server, before Redis is set up on it.
pub(crate) type RedisStream = Box<dyn RedisTransport + Send + Unpin>;

/// How a connection tries the addresses its server's name resolves to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dialling {
    /// One address after another in resolution order, each within an equal share of what is left
    /// of the deadline, as a subscription dials its one connection.
    InTurn,
    /// Every address at once, keeping the first whose connection and TLS complete, as the command
    /// pool dials the connection a publisher waits for.
    AtOnce,
}

/// What a client's entries say of its server, before its TLS files are read.
pub(crate) struct DeclaredServer {
    pub(crate) connection: ConnectionInfo,
    pub(crate) connect_timeout: ConfiguredDeadline,
}

impl DeclaredServer {
    /// The server `config` names.
    pub(crate) fn read(config: &[ClientConfigEntry]) -> Result<Self, Report<RedisClientError>> {
        let reader = ClientConfigReader::for_connector::<RedisDeclarations>(config);
        let Some(addr) = reader.optional(&ADDR) else {
            return Err(Report::new(RedisClientError::MissingConfig {
                key: ADDR.name,
            }));
        };
        let connection = addr
            .into_connection_info()
            .change_context(RedisClientError::InvalidAddress)?;
        let connect_timeout = ConfiguredDeadline::connect(reader)
            .change_context(RedisClientError::InvalidConnectTimeout)?;
        Ok(Self {
            connection,
            connect_timeout,
        })
    }
}

/// The Redis server of one client, as every connection of that client reaches it.
#[derive(Clone, Debug)]
pub(crate) struct RedisServer {
    address: ServerAddress,
    settings: RedisConnectionInfo,
    connect_timeout: ConfiguredDeadline,
}

/// Where the server listens, and what a connection to it takes.
#[derive(Clone, Debug)]
enum ServerAddress {
    Plain(Endpoint),
    Secure {
        endpoint: Endpoint,
        tls: ReplacementCaTls,
    },
    /// A secure listener whose certificate the client asks not to verify, which no connection is
    /// opened to.
    Unverified,
    #[cfg(all(unix, not(feature = "turmoil")))]
    Socket(PathBuf),
}

/// A host and port, whose name each connection resolves again.
#[derive(Clone, Debug)]
struct Endpoint {
    host: String,
    port: u16,
}

impl Endpoint {
    fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
        }
    }

    /// The endpoint's addresses now, of which there is at least one.
    async fn resolve(
        &self,
        dns: &DnsResolver,
        budget: &OperationBudget,
    ) -> Result<Vec<SocketAddr>, Report<RedisClientError>> {
        let resolved = dns.resolve(&self.host, self.port, budget.lookup()).await;
        let error = match resolved {
            Ok(addresses) => return Ok(addresses),
            Err(error) => error,
        };
        let lookup = error.current_context();
        let host = lookup.name().to_string();
        let failure = lookup.failure();
        Err(error.change_context(RedisClientError::Resolve { host, failure }))
    }

    /// The name the server's certificate must carry, whichever address accepts the connection.
    fn server_name(&self) -> Result<ServerName<'static>, Report<RedisClientError>> {
        ServerName::try_from(self.host.clone()).change_context(
            RedisClientError::InvalidServerName {
                host: self.host.clone(),
            },
        )
    }
}

/// What an address attempt puts on the TCP connection its address accepted.
enum Transport {
    Plain,
    Tls {
        connector: TlsConnector,
        server_name: ServerName<'static>,
    },
}

impl Transport {
    /// Connects to `address`.
    async fn attempt(&self, address: SocketAddr) -> Result<RedisStream, Report<RedisAttemptError>> {
        let connected = self.open(address).await;
        connected.map_err(|failure| Report::new(RedisAttemptError::Address { address, failure }))
    }

    async fn open(&self, address: SocketAddr) -> io::Result<RedisStream> {
        let stream = TcpStream::connect(address).await?;
        match self {
            Self::Plain => Ok(Box::new(stream)),
            Self::Tls {
                connector,
                server_name,
            } => {
                let secured = connector.connect(server_name.clone(), stream).await?;
                Ok(Box::new(secured))
            }
        }
    }
}

/// The step of a connection that ran out of its deadline while its addresses were tried.
const CONNECTING: &str = "connecting to the Redis server";

impl RedisServer {
    /// The server `config` names, for a client whose TLS takes its algorithms from `tls_policy`
    /// and, when it names no CA file, reads its host's trust store as `trust` says.
    ///
    /// The client's TLS files are read here, on `executor`, so one that cannot be read or used
    /// refuses the client before it connects. A plaintext address reads none.
    pub(crate) async fn open(
        config: &[ClientConfigEntry],
        trust: HostTrustReading,
        tls_policy: &OutwardTlsPolicy,
        executor: &Executor,
    ) -> Result<Self, Report<RedisClientError>> {
        let DeclaredServer {
            connection,
            connect_timeout,
        } = DeclaredServer::read(config)?;
        let address = match connection.addr() {
            ConnectionAddr::Tcp(host, port) => ServerAddress::Plain(Endpoint::new(host, *port)),
            ConnectionAddr::TcpTls { insecure: true, .. } => ServerAddress::Unverified,
            ConnectionAddr::TcpTls { host, port, .. } => {
                let reader = ClientConfigReader::for_connector::<RedisDeclarations>(config);
                let tls = ReplacementCaTls::open(reader, trust, tls_policy, executor)
                    .await
                    .change_context(RedisClientError::Tls)?;
                ServerAddress::Secure {
                    endpoint: Endpoint::new(host, *port),
                    tls,
                }
            }
            #[cfg(all(unix, not(feature = "turmoil")))]
            ConnectionAddr::Unix(path) => ServerAddress::Socket(path.clone()),
            _ => return Err(Report::new(RedisClientError::UnsupportedAddress)),
        };
        Ok(Self {
            address,
            settings: connection.redis_settings().clone(),
            connect_timeout,
        })
    }

    /// The database, credentials and protocol Redis is set up with on every connection.
    pub(crate) fn settings(&self) -> &RedisConnectionInfo {
        &self.settings
    }

    /// The deadline of opening one connection.
    pub(crate) fn connect_timeout(&self) -> ConfiguredDeadline {
        self.connect_timeout
    }

    /// The budget one connection is opened and set up within, of which its lookup takes `lookup`.
    pub(crate) fn budget(&self, lookup: LookupShare) -> OperationBudget {
        OperationBudget::start(self.connect_timeout.bound(), lookup)
    }

    /// Why a connection was not established: `step` ran out of the client's `connect_timeout_ms`.
    pub(crate) fn not_established(&self, step: &'static str) -> Report<RedisClientError> {
        Report::new(self.connect_timeout.elapsed(step))
            .change_context(RedisClientError::NotEstablished)
    }

    /// Opens one connection within `budget`, resolving a named server through `dns`.
    pub(crate) async fn connect(
        &self,
        dns: &DnsResolver,
        dialling: Dialling,
        budget: &OperationBudget,
    ) -> Result<RedisStream, Report<RedisClientError>> {
        match &self.address {
            ServerAddress::Plain(endpoint) => {
                let addresses = endpoint.resolve(dns, budget).await?;
                self.dial(&addresses, &Transport::Plain, dialling, budget)
                    .await
            }
            ServerAddress::Secure { endpoint, tls } => {
                let server_name = endpoint.server_name()?;
                let addresses = endpoint.resolve(dns, budget).await?;
                let prepared = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    timeout(budget.remaining(), tls.connection())
                )
                .await;
                let Ok(prepared) = prepared else {
                    return Err(self.not_established("preparing TLS for the Redis server"));
                };
                let config = prepared.change_context(RedisClientError::Tls)?;
                let transport = Transport::Tls {
                    connector: TlsConnector::from(config),
                    server_name,
                };
                self.dial(&addresses, &transport, dialling, budget).await
            }
            ServerAddress::Unverified => Err(Report::new(RedisClientError::UnverifiedTls)),
            #[cfg(all(unix, not(feature = "turmoil")))]
            ServerAddress::Socket(path) => self.connect_socket(path, budget).await,
        }
    }

    async fn dial(
        &self,
        addresses: &[SocketAddr],
        transport: &Transport,
        dialling: Dialling,
        budget: &OperationBudget,
    ) -> Result<RedisStream, Report<RedisClientError>> {
        match dialling {
            Dialling::InTurn => self.dial_in_turn(addresses, transport, budget).await,
            Dialling::AtOnce => self.dial_at_once(addresses, transport, budget).await,
        }
    }

    async fn dial_in_turn(
        &self,
        addresses: &[SocketAddr],
        transport: &Transport,
        budget: &OperationBudget,
    ) -> Result<RedisStream, Report<RedisClientError>> {
        let mut last_failure = None;
        for attempt in budget.attempts(addresses) {
            consume_budget().await;
            let connected = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(attempt.budget, transport.attempt(attempt.address))
            )
            .await;
            match connected {
                Ok(Ok(stream)) => return Ok(stream),
                Ok(Err(failure)) => last_failure = Some(failure),
                Err(_) => {
                    last_failure = Some(Report::new(RedisAttemptError::Address {
                        address: attempt.address,
                        failure: io::Error::from(io::ErrorKind::TimedOut),
                    }));
                }
            }
        }
        let last_failure = last_failure
            .assured("a lookup answers at least one address, and every address tried here failed");
        if budget.remaining().is_zero() {
            return Err(self
                .not_established(CONNECTING)
                .attach_printable(format!("{last_failure:#}")));
        }
        Err(last_failure.change_context(RedisClientError::Connect))
    }

    async fn dial_at_once(
        &self,
        addresses: &[SocketAddr],
        transport: &Transport,
        budget: &OperationBudget,
    ) -> Result<RedisStream, Report<RedisClientError>> {
        let mut attempts = Vec::with_capacity(addresses.len());
        for address in addresses {
            attempts.push(Box::pin(transport.attempt(*address)));
        }
        // The attempts left unfinished are dropped with their connections once one completes.
        let first = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(budget.remaining(), select_ok(attempts))
        )
        .await;
        match first {
            Ok(Ok((stream, _unfinished))) => Ok(stream),
            Ok(Err(last_failure)) => Err(last_failure.change_context(RedisClientError::Connect)),
            Err(_) => Err(self.not_established(CONNECTING)),
        }
    }

    #[cfg(all(unix, not(feature = "turmoil")))]
    async fn connect_socket(
        &self,
        path: &std::path::Path,
        budget: &OperationBudget,
    ) -> Result<RedisStream, Report<RedisClientError>> {
        let connecting = nervix_primitives::net::UnixStream::connect(path);
        let connected = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(budget.remaining(), connecting)
        )
        .await;
        match connected {
            Ok(Ok(stream)) => Ok(Box::new(stream)),
            Ok(Err(failure)) => {
                let attempt = RedisAttemptError::Socket {
                    path: path.to_path_buf(),
                    failure,
                };
                Err(Report::new(attempt).change_context(RedisClientError::Connect))
            }
            Err(_) => Err(self.not_established("connecting to the Redis socket")),
        }
    }
}
