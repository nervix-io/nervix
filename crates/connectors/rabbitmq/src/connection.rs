//! How a RabbitMQ client reaches its broker.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading a client's `addr`, CA file, client identity and `connect_timeout_ms` into
//!   the broker it connects to, resolving the broker host through the node resolver for every
//!   connection, the budget and order of the address attempts, the TLS handshake against the
//!   configured host with the client's identity, telling a broker's refusal of the TLS session
//!   from a failed handshake, handing the established transport to Lapin for the AMQP handshake,
//!   the budget its owner opens a channel within, the bound its owner puts on the deliveries a
//!   consumer of the connection buffers before Lapin stops reading it, keeping the broker's answer
//!   to a step it refused beneath its owner's context, and ending a connection that does not open
//!   within that budget.
//! - **Depends on.** The connector contract's client configuration helpers, TLS files and
//!   deadlines, the crate's address and answer owners, `nervix-dns`, `error-stack`, the recovery
//!   classes, Rustls's alert type, Lapin's transport hook and its async runtime, `socket2` for the
//!   second handle on a connection's socket, and the primitives boundary's timers and bounded queue.
//! - **Must not know.** Queues, consumers, publisher confirms, the host's retry policy, or Models.
//!
//! Current boundary violation: a client's CA file and identity files are read with blocking file I/O
//! on the asynchronous task that opens an emitter or resumes an ingestor instance, where the node's
//! bounded executor owns blocking work.
//!
//! # One connection
//!
//! Every connection resolves the broker host again through the node resolver, so an expired answer
//! is replaced before anything is dialled. The addresses are tried in resolution order, each within
//! an equal share of what remains of the client's `connect_timeout_ms`, so an address that cannot
//! connect leaves time for the next. An `amqps` connection then completes its TLS handshake within
//! what is left, verifying the broker certificate against the host the address names, whichever of
//! its addresses was dialled, and presenting the client's certificate and key when it names them.
//! Only then does Lapin start, and it runs the AMQP handshake over that
//! transport within what is still left. The ingestor then opens its channel and starts its consumer,
//! and the emitter opens its channel and looks its destination up, within the rest, so
//! `connect_timeout_ms` bounds every step before the entity is ready, and a connection that runs out
//! of it at any step is reported naming the key and its bound.
//!
//! Lapin's own reconnection stays off, so it asks for a transport exactly once per connection. A
//! connection that is lost is replaced by the caller opening a new one, which resolves again.
//!
//! # A connection that does not open
//!
//! Lapin runs a connection's IO on a thread of its own from the start of the AMQP handshake, and
//! that thread ends only once its socket fails or the broker closes the connection, so a broker
//! that never answers would keep both for ever. Before the transport is handed over, the connection
//! therefore takes a second handle on its TCP socket. Until the connection is open, its handshake
//! done, its owner's channel opened and the ingestor's consumer started or the emitter's destination
//! found, dropping that handle shuts the socket down, whether the budget ran out, a step failed or
//! the caller stopped waiting. Every read and write of Lapin's loop then fails, the loop and its
//! thread end, and the socket closes. A connection that opened lets the handle go and keeps its
//! socket. Nothing here outlives the connection: the resolver belongs to the node, and a connection
//! that fails before its AMQP handshake has started no Lapin thread.
//!
//! # Addresses
//!
//! The broker is the host and port of the client's `addr`, an AMQP URI that the crate's address
//! owner reads the same way it was checked before the client was committed: a literal IPv4 or IPv6
//! address is dialled as written, and a name is resolved.
//!
//! # A broker that refuses the TLS session
//!
//! A broker ends a TLS session it refuses with an alert, such as one that requires a client
//! certificate and receives none. Under TLS 1.2 the alert ends the handshake. Under TLS 1.3 the
//! client's side of the handshake completes before the broker checks the client's certificate, so
//! the alert arrives on the first read of the AMQP handshake instead. Either way the failure is the
//! broker's refusal, naming the alert, rather than a failed handshake.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    io,
    net::{Shutdown, SocketAddr},
    num::NonZeroUsize,
    path::PathBuf,
    time::Duration,
};

use async_rs::{
    Runtime, Tokio, TokioRuntime,
    traits::{Reactor, RuntimeKit},
};
use error_stack::{Context, Report, ResultExt as _};
use lapin::{
    AsyncTcpStream, Connection, ConnectionProperties,
    tcp::{Identity, TLSConfig},
    uri::AMQPScheme,
};
use meticulous::OptionExt as _;
use nervix_connector::{
    ClientConfigError, ClientConfigReader, ClientConfigReaderExt as _, ConfiguredDeadline,
    DeadlineElapsed, TlsFile, client_tls_paths,
};
use nervix_connector_rabbitmq_declarations::{ADDR, RabbitMqDeclarations};
use nervix_dns::{DnsLookupFailure, DnsResolver, LookupShare, OperationBudget};
use nervix_models::ClientConfigEntry;
use nervix_primitives::{collections::ConcurrentQueue, time::timeout};
use nervix_recovery::Discarded as _;
use rustls::AlertDescription;
use socket2::{SockRef, Socket};
use thiserror::Error;

use crate::{address::RabbitMqAddress, answer::BrokerAnswer};

mod publish_transport;

pub(crate) use publish_transport::PublishProgress;
use publish_transport::{ObservedBrokerStream, PublishReactor};

/// The transport Lapin runs the AMQP protocol over, on the Tokio reactor.
type BrokerStream = AsyncTcpStream<<Tokio as Reactor>::TcpStream>;

/// Why a RabbitMQ client could not open a connection to its broker.
#[derive(Debug, Error)]
pub enum RabbitMqConnectError {
    /// The client's `addr` is missing or is not an AMQP URI.
    #[error("invalid {connector} client address", connector = crate::CONNECTOR)]
    InvalidAddress,
    /// The client's `connect_timeout_ms` breaks the deadline rule.
    #[error(
        "invalid {connector} client connect_timeout_ms",
        connector = crate::CONNECTOR
    )]
    InvalidConnectTimeout,
    /// The CA file an `amqps` client names could not be read, or the driver cannot parse it.
    #[error("invalid {connector} CA certificate", connector = crate::CONNECTOR)]
    InvalidCaCertificate,
    /// The client names one of `tls_cert_file` and `tls_key_file` without the other.
    #[error(
        "{connector} client authentication requires both 'tls_cert_file' and 'tls_key_file'",
        connector = crate::CONNECTOR
    )]
    IncompleteClientIdentity,
    /// The `tls_cert_file` an `amqps` client names could not be read or holds no PEM certificate.
    #[error("invalid {connector} client certificate", connector = crate::CONNECTOR)]
    InvalidClientCertificate,
    /// The `tls_key_file` an `amqps` client names could not be read or holds no PEM private key.
    #[error("invalid {connector} client private key", connector = crate::CONNECTOR)]
    InvalidClientKey,
    /// The broker host did not resolve through the node resolver.
    #[error(
        "resolving {connector} host '{host}' failed: {failure}",
        connector = crate::CONNECTOR
    )]
    Resolve {
        host: String,
        failure: DnsLookupFailure,
    },
    /// No address of the broker host accepted a TCP connection within the budget.
    #[error(
        "no address of {connector} host '{host}' accepted a connection",
        connector = crate::CONNECTOR
    )]
    Unreachable { host: String },
    /// The node could not take the second handle on the connection's socket that ends the
    /// connection if it does not open within the budget, such as when it has no file descriptor
    /// left.
    #[error(
        "the socket of the connection to {connector} host '{host}' could not be held",
        connector = crate::CONNECTOR
    )]
    SocketUnavailable { host: String },
    /// The TLS handshake failed or did not finish within the budget, including a broker
    /// certificate that does not name the host.
    #[error(
        "the TLS handshake with {connector} host '{host}' failed",
        connector = crate::CONNECTOR
    )]
    TlsHandshake { host: String },
    /// The broker ended the TLS session with `alert`, such as one that requires a client
    /// certificate and received none or one it does not accept.
    #[error(
        "{connector} host '{host}' refused the TLS session with alert {alert:?}",
        connector = crate::CONNECTOR
    )]
    TlsRefused {
        host: String,
        alert: AlertDescription,
    },
    #[error("the {connector} client runtime is unavailable", connector = crate::CONNECTOR)]
    RuntimeUnavailable,
    /// The broker refused or broke off the AMQP handshake, such as for rejected credentials or an
    /// unknown virtual host, or did not finish it within the budget.
    #[error(
        "the AMQP handshake with {connector} host '{host}' failed",
        connector = crate::CONNECTOR
    )]
    AmqpHandshake { host: String },
}

impl RabbitMqConnectError {
    /// Whether the client's own configuration is at fault, rather than the broker or the path to
    /// it.
    pub fn is_configuration(&self) -> bool {
        match self {
            Self::InvalidAddress
            | Self::InvalidConnectTimeout
            | Self::InvalidCaCertificate
            | Self::IncompleteClientIdentity
            | Self::InvalidClientCertificate
            | Self::InvalidClientKey => true,
            Self::Resolve { .. }
            | Self::Unreachable { .. }
            | Self::SocketUnavailable { .. }
            | Self::TlsHandshake { .. }
            | Self::TlsRefused { .. }
            | Self::RuntimeUnavailable
            | Self::AmqpHandshake { .. } => false,
        }
    }
}

/// Why one address of the broker host took no connection, as the failure of a connection that no
/// address accepted keeps it, beside the other addresses it tried.
#[derive(Debug, Error)]
enum AddressAttemptFailure {
    /// The address refused the connection, or connecting to it failed.
    #[error("{address}: {failure}")]
    Failed {
        address: SocketAddr,
        failure: io::Error,
    },
    /// The address took no connection within its share of the budget.
    #[error("{address}: no connection within {share:?}")]
    Silent {
        address: SocketAddr,
        share: Duration,
    },
}

/// Lapin asked a connection's transport hook for a second transport. A connection is given its
/// transport once, because Lapin's own reconnection stays off: a lost connection is replaced by a
/// new one.
#[derive(Debug, Error)]
#[error(
    "a {connector} connection is given its transport once; a lost connection is replaced by a new \
     one",
    connector = crate::CONNECTOR
)]
struct TransportTakenTwice;

/// Why one round trip that opens a connection did not complete.
#[derive(Debug)]
pub(crate) enum OpeningStepFailure {
    /// The broker or the connection failed the round trip.
    Failed(lapin::Error),
    /// The round trip ran out of what remained of the client's `connect_timeout_ms`.
    Elapsed(DeadlineElapsed),
}

impl OpeningStepFailure {
    /// The alert the broker ended its TLS session with, when that ended the step.
    fn tls_alert(&self) -> Option<AlertDescription> {
        let Self::Failed(error) = self else {
            return None;
        };
        let lapin::ErrorKind::IOError(error) = error.kind() else {
            return None;
        };
        received_alert(error)
    }

    /// The broker's answer to the step, when it ended the step with one.
    pub(crate) fn answer(&self) -> Option<BrokerAnswer> {
        match self {
            Self::Failed(error) => BrokerAnswer::of(error),
            Self::Elapsed(_) => None,
        }
    }

    /// This failure beneath `context`, its owner's name for the step that failed, with its text
    /// leading the report. The broker's answer to the step and a deadline that ran out stay the typed
    /// cause beneath `context`. A failure no broker answered keeps the driver's error, typed, as the
    /// attachment that leads the report, so `context`, which names the step, stays the deepest cause
    /// an ingestor shows, and the driver's error what an emitter shows.
    pub(crate) fn beneath<C: Context>(self, context: C) -> Report<C> {
        match self {
            Self::Failed(error) => match BrokerAnswer::of(&error) {
                Some(answer) => {
                    let message = answer.to_string();
                    Report::new(answer)
                        .change_context(context)
                        .attach_printable(message)
                }
                None => Report::new(context).attach_printable(error),
            },
            Self::Elapsed(elapsed) => {
                let message = elapsed.to_string();
                Report::new(elapsed)
                    .change_context(context)
                    .attach_printable(message)
            }
        }
    }
}

/// What remains of one connection's `connect_timeout_ms` for the steps that open it after its TLS
/// handshake: the AMQP handshake and its owner's channel.
struct OpeningBudget {
    deadline: OperationBudget,
    connect_timeout: ConfiguredDeadline,
}

impl OpeningBudget {
    /// `step`, one round trip that opens the connection, within what remains of the budget.
    /// Running out of it is reported as `operation`, naming `connect_timeout_ms`.
    async fn within<T>(
        &self,
        operation: &'static str,
        step: impl Future<Output = lapin::Result<T>>,
    ) -> Result<T, OpeningStepFailure> {
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.deadline.remaining(), step)
        )
        .await
        {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err(OpeningStepFailure::Failed(error)),
            Err(_) => Err(OpeningStepFailure::Elapsed(
                self.connect_timeout.elapsed(operation),
            )),
        }
    }
}

/// A connection the broker accepted, whose owner is still opening the channel it reads or
/// publishes through, or looking its destination up, within what remains of the client's
/// `connect_timeout_ms`.
///
/// Dropped before [`Self::opened`], it shuts its socket down, which ends Lapin's IO loop and the
/// thread it runs on, and closes the socket.
pub(crate) struct OpeningConnection {
    connection: Connection,
    socket: OpeningSocket,
    budget: OpeningBudget,
}

impl OpeningConnection {
    pub(crate) fn connection(&self) -> &Connection {
        &self.connection
    }

    /// `step`, one round trip that opens the channel, within what remains of the connection's
    /// budget. Running out of it is reported as `operation`, naming `connect_timeout_ms`.
    pub(crate) async fn within_budget<T>(
        &self,
        operation: &'static str,
        step: impl Future<Output = lapin::Result<T>>,
    ) -> Result<T, OpeningStepFailure> {
        self.budget.within(operation, step).await
    }

    /// The connection, open: it keeps its socket from now on.
    pub(crate) fn opened(self) -> Connection {
        let Self {
            connection, socket, ..
        } = self;
        socket.release();
        connection
    }

    /// The connection, open, retaining a fallback socket handle and the client's
    /// `connect_timeout_ms` deadline so the owner can run a bounded AMQP `Connection.Close` and
    /// fall back to shutting down the socket if the broker does not answer.
    pub(crate) fn opened_closable(self) -> OpenedConnection {
        let Self {
            connection,
            socket,
            budget,
        } = self;
        OpenedConnection {
            connection,
            socket: socket.into_close_socket(),
            close_timeout: budget.connect_timeout,
        }
    }
}

/// An open AMQP connection with the fallback socket handle and deadline its owner uses to close it
/// cleanly within a bounded wait.
pub(crate) struct OpenedConnection {
    pub(crate) connection: Connection,
    pub(crate) socket: CloseSocket,
    pub(crate) close_timeout: ConfiguredDeadline,
}

/// A second handle on the TCP socket of an open connection, used only as a fallback when AMQP
/// `Connection.Close` fails or times out so Lapin's IO loop and socket still terminate.
pub(crate) struct CloseSocket {
    socket: Option<Socket>,
}

impl CloseSocket {
    /// Shuts down both directions of the socket, ending Lapin's IO loop when a graceful AMQP
    /// close did not complete.
    pub(crate) fn shutdown(&mut self) {
        if let Some(socket) = self.socket.take() {
            socket.shutdown(Shutdown::Both).discarded(
                "shutting a socket down fails only once it is no longer connected, and Lapin's \
                 loop already sees that connection end",
            );
        }
    }
}

/// A second handle on the TCP socket of a connection that is still opening, whose other handle
/// Lapin's IO loop owns.
///
/// Dropping it shuts the socket down: every read and write of that loop fails, so the loop and its
/// thread end and the socket closes. A connection that opened releases it instead.
struct OpeningSocket {
    socket: Option<Socket>,
}

impl OpeningSocket {
    /// A second handle on the socket of `stream`, which the connection to `host` dialled.
    fn hold(stream: &<Tokio as Reactor>::TcpStream, host: &str) -> RabbitMqConnectResult<Self> {
        let socket = SockRef::from(stream.get_ref())
            .try_clone()
            .map_err(|error| {
                Report::new(RabbitMqConnectError::SocketUnavailable {
                    host: host.to_string(),
                })
                .attach_printable(error)
            })?;
        Ok(Self {
            socket: Some(socket),
        })
    }

    /// Lets the socket go without shutting it down, once its connection is open.
    fn release(mut self) {
        drop(self.socket.take());
    }

    /// Transfers the socket handle into a [`CloseSocket`] that shuts down the socket only when
    /// explicitly asked on close fallback.
    fn into_close_socket(mut self) -> CloseSocket {
        CloseSocket {
            socket: self.socket.take(),
        }
    }
}

impl Drop for OpeningSocket {
    fn drop(&mut self) {
        let Some(socket) = self.socket.take() else {
            return;
        };
        socket.shutdown(Shutdown::Both).discarded(
            "shutting a socket down fails only once it is no longer connected, and Lapin's loop \
             already sees that connection end",
        );
    }
}

/// The transport a connection dialled, with the second handle on its socket.
struct DialledBroker {
    stream: BrokerStream,
    socket: OpeningSocket,
}

pub(crate) type RabbitMqConnectResult<T> = Result<T, Report<RabbitMqConnectError>>;

/// The alert a broker ended its TLS session with, when `error` is that ending: Rustls reports a
/// received alert as the cause of the I/O error its stream fails with.
fn received_alert(error: &io::Error) -> Option<AlertDescription> {
    let cause = error.get_ref()?;
    let Some(rustls::Error::AlertReceived(alert)) = cause.downcast_ref::<rustls::Error>() else {
        return None;
    };
    Some(*alert)
}

/// The broker one RabbitMQ client connects to, and the node resolver its host resolves through.
pub(crate) struct RabbitMqBroker {
    /// The client's `addr`.
    address: RabbitMqAddress,
    transport: BrokerTransport,
    dns: DnsResolver,
    /// How long one connection may take, from resolving the host until its owner's channel is
    /// open.
    connect_timeout: ConfiguredDeadline,
    /// How many deliveries a consumer of each connection may buffer before Lapin stops reading the
    /// connection, so that TCP holds the broker back; unbounded where the owner sets none.
    consumer_buffer: Option<NonZeroUsize>,
    /// The largest delivery body, in bytes, a consumer of each connection assembles: Lapin reads a
    /// larger one past frame by frame and yields its refusal instead. Unbounded where the owner
    /// sets none.
    max_delivery_size: Option<NonZeroUsize>,
}

/// How a connection to the broker is carried, as the scheme of its address says.
enum BrokerTransport {
    /// `amqp`: plain TCP.
    Plain,
    /// `amqps`: TLS over TCP, trusting the platform roots and the PEM CA chain of the client's
    /// `tls_ca_file` when it names one, and presenting the client's identity when it names one.
    Tls {
        ca: Option<TlsFile>,
        identity: Option<ClientIdentity>,
    },
}

/// The certificate chain and private key an `amqps` connection presents, as the PEM text of the
/// client's `tls_cert_file` and `tls_key_file`.
struct ClientIdentity {
    certificate_chain: Vec<u8>,
    private_key: Vec<u8>,
}

impl ClientIdentity {
    /// The identity `reader` reads, when the client names one: blocking I/O on two small local
    /// files, once for each broker [`RabbitMqBroker::from_config`] reads.
    fn of_config(reader: ClientConfigReader<'_>) -> RabbitMqConnectResult<Option<Self>> {
        let tls = client_tls_paths(reader);
        match (tls.cert_file, tls.key_file) {
            (None, None) => Ok(None),
            (Some(certificate_file), Some(key_file)) => {
                let identity = Self::read(certificate_file, key_file)?;
                Ok(Some(identity))
            }
            (Some(_), None) | (None, Some(_)) => {
                Err(Report::new(RabbitMqConnectError::IncompleteClientIdentity))
            }
        }
    }

    /// The identity in `certificate_file` and `key_file`, refused unless the first holds at least
    /// one PEM certificate and the second a PEM private key, as the TLS handshake reads them.
    fn read(certificate_file: PathBuf, key_file: PathBuf) -> RabbitMqConnectResult<Self> {
        let certificate_chain = TlsFile::read(certificate_file, "TLS certificate")
            .change_context(RabbitMqConnectError::InvalidClientCertificate)?;
        certificate_chain
            .required_certificates()
            .change_context(RabbitMqConnectError::InvalidClientCertificate)?;
        let private_key = TlsFile::read(key_file, "TLS private key")
            .change_context(RabbitMqConnectError::InvalidClientKey)?;
        private_key
            .required_private_key()
            .change_context(RabbitMqConnectError::InvalidClientKey)?;
        Ok(Self {
            certificate_chain: certificate_chain.into_pem(),
            private_key: private_key.into_pem(),
        })
    }

    /// The identity as the TLS handshake presents it.
    fn presented(&self) -> Identity<'_, '_> {
        Identity::PKCS8 {
            pem: &self.certificate_chain,
            key: &self.private_key,
        }
    }
}

impl RabbitMqBroker {
    /// The broker `entries` name. Reads the CA file and the client identity an `amqps` client
    /// names: blocking I/O on small local files, once when an emitter opens and for each connection
    /// of an ingestor instance.
    pub(crate) fn from_config(
        entries: &[ClientConfigEntry],
        dns: DnsResolver,
    ) -> RabbitMqConnectResult<Self> {
        let reader = ClientConfigReader::for_connector::<RabbitMqDeclarations>(entries);
        let addr = reader
            .required_config(&ADDR)
            .change_context(RabbitMqConnectError::InvalidAddress)?;
        let address =
            RabbitMqAddress::parse(addr).change_context(RabbitMqConnectError::InvalidAddress)?;
        let connect_timeout = ConfiguredDeadline::connect(reader)
            .change_context(RabbitMqConnectError::InvalidConnectTimeout)?;
        let transport = match address.scheme() {
            AMQPScheme::AMQP => BrokerTransport::Plain,
            AMQPScheme::AMQPS => BrokerTransport::Tls {
                ca: Self::ca(reader)?,
                identity: ClientIdentity::of_config(reader)?,
            },
        };
        Ok(Self {
            address,
            transport,
            dns,
            connect_timeout,
            consumer_buffer: None,
            max_delivery_size: None,
        })
    }

    /// The broker whose connections stop being read while a consumer of them buffers `capacity`
    /// deliveries its owner has not taken, or, without a capacity, whose consumers buffer what the
    /// broker sends.
    pub(crate) fn with_consumer_buffer(mut self, capacity: Option<NonZeroUsize>) -> Self {
        self.consumer_buffer = capacity;
        self
    }

    /// The broker whose connections' consumers refuse a delivery whose body is larger than `limit`
    /// bytes without assembling it: Lapin drops each frame of that body as it arrives and yields
    /// the refusal in the delivery's place.
    pub(crate) fn with_max_delivery_size(mut self, limit: NonZeroUsize) -> Self {
        self.max_delivery_size = Some(limit);
        self
    }

    /// What Lapin is told about a connection: the bounds on what a consumer of it buffers, how many
    /// deliveries and how large a body, where its owner sets them.
    fn connection_properties(&self) -> ConnectionProperties {
        let mut properties = ConnectionProperties::default();
        if let Some(capacity) = self.consumer_buffer {
            properties = properties.with_max_buffered_deliveries(capacity);
        }
        if let Some(limit) = self.max_delivery_size {
            properties = properties.with_max_delivery_size(limit);
        }
        properties
    }

    /// The client's `tls_ca_file`, when it names one.
    fn ca(reader: ClientConfigReader<'_>) -> RabbitMqConnectResult<Option<TlsFile>> {
        let Some(ca_file) = client_tls_paths(reader).ca_file else {
            return Ok(None);
        };
        let ca = TlsFile::read(ca_file, "TLS CA certificate")
            .change_context(RabbitMqConnectError::InvalidCaCertificate)?;
        Self::ca_chain(&ca)?;
        Ok(Some(ca))
    }

    /// The PEM CA chain of `ca`, as the text the TLS handshake takes.
    fn ca_chain(ca: &TlsFile) -> RabbitMqConnectResult<&str> {
        ca.text()
            .change_context(RabbitMqConnectError::InvalidCaCertificate)
    }

    /// The host the client's address names, as it is resolved and as the broker certificate has
    /// to name it.
    fn host(&self) -> &str {
        self.address.host()
    }

    /// Start a connection to the broker within the client's `connect_timeout_ms`, through its
    /// AMQP handshake; its owner opens its channel within the rest of the budget. The module
    /// documentation describes each step.
    pub(crate) async fn connect(&self) -> RabbitMqConnectResult<OpeningConnection> {
        self.connect_within(self.connect_timeout, None).await
    }

    pub(crate) async fn connect_observing_publishes(
        &self,
        progress: PublishProgress,
    ) -> RabbitMqConnectResult<OpeningConnection> {
        self.connect_within(self.connect_timeout, Some(progress))
            .await
    }

    async fn connect_within(
        &self,
        connect_timeout: ConfiguredDeadline,
        progress: Option<PublishProgress>,
    ) -> RabbitMqConnectResult<OpeningConnection> {
        let deadline = OperationBudget::start(connect_timeout.bound(), LookupShare::Whole);
        let runtime = lapin::runtime::default_runtime().map_err(|error| {
            Report::new(RabbitMqConnectError::RuntimeUnavailable).attach_printable(error)
        })?;
        let addresses = self.resolve(&deadline).await?;
        let DialledBroker { stream, socket } = self
            .dial(&runtime, &addresses, &deadline, connect_timeout)
            .await?;
        let stream = self.secure(stream, &deadline, connect_timeout).await?;
        let budget = OpeningBudget {
            deadline,
            connect_timeout,
        };
        let connection = if let Some(progress) = progress {
            let stream = AsyncTcpStream::Plain(ObservedBrokerStream::new(stream, progress));
            self.handshake(PublishReactor::runtime(runtime), stream, &budget)
                .await?
        } else {
            self.handshake(runtime, stream, &budget).await?
        };
        Ok(OpeningConnection {
            connection,
            socket,
            budget,
        })
    }

    /// Every address the broker host resolves to now, within the connection budget.
    async fn resolve(&self, deadline: &OperationBudget) -> RabbitMqConnectResult<Vec<SocketAddr>> {
        let host = self.host();
        let resolved = self
            .dns
            .resolve(host, self.address.port(), deadline.lookup())
            .await;
        match resolved {
            Ok(addresses) => Ok(addresses),
            Err(report) => {
                let failure = report.current_context().failure();
                Err(report.change_context(RabbitMqConnectError::Resolve {
                    host: host.to_string(),
                    failure,
                }))
            }
        }
    }

    /// A TCP stream to the first of `addresses` that accepts one, trying them in order, each within
    /// an equal share of what remains of the connection budget, with the second handle on its
    /// socket. When no address accepted, the failure keeps why each address took none, in the order
    /// they were tried, and names `connect_timeout` beneath the unreachable host when the budget ran
    /// out.
    async fn dial(
        &self,
        runtime: &TokioRuntime,
        addresses: &[SocketAddr],
        deadline: &OperationBudget,
        connect_timeout: ConfiguredDeadline,
    ) -> RabbitMqConnectResult<DialledBroker> {
        let mut failures = Vec::new();
        for attempt in deadline.attempts(addresses) {
            nervix_primitives::task::consume_budget().await;
            let address = attempt.address;
            let share = attempt.budget;
            match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(share, runtime.tcp_connect_addr(address))
            )
            .await
            {
                Ok(Ok(stream)) => {
                    let socket = OpeningSocket::hold(&stream, self.host())?;
                    return Ok(DialledBroker {
                        stream: AsyncTcpStream::Plain(stream),
                        socket,
                    });
                }
                Ok(Err(failure)) => {
                    failures.push(AddressAttemptFailure::Failed { address, failure })
                }
                Err(_) => failures.push(AddressAttemptFailure::Silent { address, share }),
            }
        }
        let unreachable = RabbitMqConnectError::Unreachable {
            host: self.host().to_string(),
        };
        let mut report = if deadline.remaining().is_zero() {
            Report::new(connect_timeout.elapsed("connecting to the broker"))
                .change_context(unreachable)
        } else {
            Report::new(unreachable)
        };
        for attempt in failures {
            report = report.attach_printable(attempt);
        }
        Err(report)
    }

    /// `stream` itself for `amqp`; for `amqps`, `stream` once its TLS handshake has verified the
    /// broker certificate against the configured host and presented the client's identity, within
    /// what remains of the budget.
    async fn secure(
        &self,
        stream: BrokerStream,
        deadline: &OperationBudget,
        connect_timeout: ConfiguredDeadline,
    ) -> RabbitMqConnectResult<BrokerStream> {
        let BrokerTransport::Tls { ca, identity } = &self.transport else {
            return Ok(stream);
        };
        let cert_chain = match ca {
            Some(ca) => Some(Self::ca_chain(ca)?),
            None => None,
        };
        let config = TLSConfig {
            identity: identity.as_ref().map(ClientIdentity::presented),
            cert_chain,
        };
        let remaining = deadline.remaining();
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(remaining, stream.into_tls(self.host(), config))
        )
        .await
        {
            Ok(Ok(secured)) => Ok(secured),
            Ok(Err(error)) => Err(self.tls_failure(error)),
            Err(_) => Err(Report::new(
                connect_timeout.elapsed("the TLS handshake with the broker"),
            )
            .change_context(RabbitMqConnectError::TlsHandshake {
                host: self.host().to_string(),
            })),
        }
    }

    /// A failed TLS handshake with the broker: the client's CA file when the driver could not parse
    /// it, the broker's refusal when it ended the session with an alert, otherwise a handshake that
    /// failed.
    fn tls_failure(&self, error: io::Error) -> Report<RabbitMqConnectError> {
        if let Some(damaged) = self.damaged_ca(&error) {
            return damaged.change_context(RabbitMqConnectError::InvalidCaCertificate);
        }
        let host = self.host().to_string();
        let failure = match received_alert(&error) {
            Some(alert) => RabbitMqConnectError::TlsRefused { host, alert },
            None => RabbitMqConnectError::TlsHandshake { host },
        };
        Report::new(failure).attach_printable(error)
    }

    /// How the client's CA file is damaged, when `error` is the driver's refusal of invalid data
    /// that no TLS session ended with.
    ///
    /// The driver reads the file by rules of its own and says neither which file it refused nor
    /// why, so the file is judged here only once the driver has refused.
    fn damaged_ca(&self, error: &io::Error) -> Option<Report<ClientConfigError>> {
        let BrokerTransport::Tls { ca: Some(ca), .. } = &self.transport else {
            return None;
        };
        if error.kind() != io::ErrorKind::InvalidData || error.get_ref()?.is::<rustls::Error>() {
            return None;
        }
        ca.certificates().err()
    }

    /// Run the AMQP handshake over `stream`, within what remains of the budget.
    ///
    /// Lapin asks its transport hook for a stream once per connection, since its own reconnection
    /// stays off; the hook takes the stream established here from a queue of one. A handshake that
    /// runs out of the budget names `connect_timeout_ms` beneath the failed handshake; the caller
    /// drops the socket's second handle, which ends the loop Lapin started.
    async fn handshake<RK: RuntimeKit + Clone + Send + Sync + 'static>(
        &self,
        runtime: Runtime<RK>,
        stream: AsyncTcpStream<<RK as Reactor>::TcpStream>,
        budget: &OpeningBudget,
    ) -> RabbitMqConnectResult<Connection> {
        // The transports one handshake hands Lapin's transport hook: the stream established
        // above, which the hook takes once.
        #[cfg_attr(
            nervix_lint,
            nervix::constant(
                fixed,
                reason = "lapin asks its transport hook for a stream once per connection, and a \
                          handshake hands it the one stream it established"
            )
        )]
        const HANDED_OVER_TRANSPORTS: usize = 1;
        let handed_over = ConcurrentQueue::bounded(HANDED_OVER_TRANSPORTS);
        handed_over
            .push(stream)
            .ok()
            .assured("a new queue of one has room for its one transport");
        let connected = Connection::connector(
            self.address.uri().clone(),
            runtime,
            async move |_uri, _runtime| {
                let handed = handed_over.pop();
                match handed {
                    Ok(stream) => Ok(stream),
                    Err(_) => Err(lapin::Error::from(io::Error::other(TransportTakenTwice))),
                }
            },
            self.connection_properties(),
        );
        let handshake = budget
            .within("the AMQP handshake with the broker", connected)
            .await;
        match handshake {
            Ok(connection) => Ok(connection),
            Err(failure) => {
                let host = self.host().to_string();
                // Under TLS 1.3 a broker's refusal arrives on the handshake's first read.
                let context = match failure.tls_alert() {
                    Some(alert) => RabbitMqConnectError::TlsRefused { host, alert },
                    None => RabbitMqConnectError::AmqpHandshake { host },
                };
                Err(failure.beneath(context))
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
