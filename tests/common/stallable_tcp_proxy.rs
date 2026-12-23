//! A loopback TCP proxy a scenario stands in front of one dependency and pauses, or stands alone as
//! an endpoint that never answers.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** One loopback listener on a port drawn from the harness pool, each connection it
//!   accepted with its client's address, when it accepted it and when it stopped serving it, the
//!   connections it forwards to its dependency or holds unanswered, the gate that pauses both
//!   directions of every forwarded one, the stall that pauses chosen connections for good while it
//!   forwards every other one, resetting them, cutting the connection that carries a client's
//!   byte past an armed count with or without its dependency's side, rewriting the broker address
//!   a Pulsar topic lookup answers with and, when a scenario sets one, the maximum message size a
//!   Pulsar broker's handshake announces, and when a ready producer-creation reply or a broker's
//!   close of a producer reached its client.
//! - **Depends on.** Tokio's TCP sockets and codecs, the primitives boundary's channels and
//!   cancellation, the harness port pool, and the Pulsar frame codec.
//! - **Must not know.** DNS, Nervix, or the protocol a forwarded connection carries beyond Pulsar's
//!   handshake, lookup and producer-creation answers and a broker's close of a producer.
//!
//! # Why the port comes from the pool
//!
//! A scenario counts the connections its client opens through this proxy. A port zero bind can be
//! handed a port the pool still reserves for another scenario, a stopped node's among them, whose
//! peers keep dialing it, and every one of those dials would count as the scenario's own. The pool
//! hands out no port anything may still dial, so the proxy listens on one drawn from it.

use std::{
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use futures_util::SinkExt;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener as TokioTcpListener, TcpSocket, TcpStream},
    stream::StreamExt,
    sync::{CancellationToken, watch},
    task::JoinHandle,
    time::{Instant, sleep},
};
use nervix_recovery::Discarded as _;
use pulsar::message::Codec as PulsarCodec;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::port_pool::{next_port, release_test_ports};

const HOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// The pending connections a listener whose send buffer the proxy sizes keeps, Tokio's own
/// listener backlog.
const LISTEN_BACKLOG: u32 = 1024;

/// A loopback TCP proxy in front of one dependency that a scenario can pause, and whose forwarded
/// connections it can reset, without touching the dependency other scenarios share. A silent one has
/// no dependency: it accepts every connection and never answers on it.
#[derive(Debug)]
pub(crate) struct StallableTcpProxy {
    local_addr: std::net::SocketAddr,
    /// Each connection the proxy accepted, in the order it accepted them. Each follows the pause
    /// and reset controls from the moment it is recorded.
    accepted: watch::Sender<Vec<AcceptedConnection>>,
    paused: watch::Sender<bool>,
    /// Signalled to reset every connection the proxy forwards at that moment.
    resets: watch::Sender<()>,
    /// The connections a stall holds.
    stall: watch::Sender<Stall>,
    /// How many more bytes clients may write before the proxy cuts the connection that carries
    /// the next one, counted across every connection it forwards.
    cut: watch::Sender<CutState>,
    /// The maximum message size each Pulsar handshake the proxy forwards from now on announces in
    /// place of the broker's, when a scenario set one.
    announced_max_message_size: watch::Sender<Option<i32>>,
    /// The bytes the proxy handed its clients' connections from the dependency, across every
    /// connection it forwards as plain TCP.
    delivered: watch::Sender<u64>,
    cancellation: CancellationToken,
    task: JoinHandle<()>,
}

/// What an armed cut leaves of the dependency's side of the connection it cuts. The client's side is
/// reset either way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DependencySide {
    /// Its stream ends in order right behind the last byte the proxy forwarded.
    Ends,
    /// It stays open until the proxy stops, as it does when a client vanishes. A dependency that
    /// abandons what it has read but not yet handled once its connection ends, as RabbitMQ does
    /// with a publish, gets to handle all of it.
    StaysOpen,
}

/// Whether the proxy cuts a connection once clients have written a number of bytes through it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CutState {
    /// No cut is armed: the proxy forwards every byte.
    Unarmed,
    /// The proxy forwards `remaining` more client bytes, then cuts the connection carrying the
    /// next one and leaves `dependency` of its other side.
    Armed {
        remaining: usize,
        dependency: DependencySide,
    },
    /// The armed cut ended a connection. Later connections are forwarded as before.
    Fired,
}

/// What the proxy does with the bytes one read from a client returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CutAdmission {
    /// Forward every byte of the read.
    Forward,
    /// Forward the first `forwarded` bytes of the read, then cut the connection and leave
    /// `dependency` of its other side.
    Cut {
        forwarded: usize,
        dependency: DependencySide,
    },
}

impl CutState {
    /// Take `read` client bytes from the armed budget: forward them while it lasts, and cut the
    /// connection at the first byte past it.
    fn admit(&mut self, read: usize) -> CutAdmission {
        let Self::Armed {
            remaining,
            dependency,
        } = *self
        else {
            return CutAdmission::Forward;
        };
        match remaining.checked_sub(read) {
            Some(left) => {
                *self = Self::Armed {
                    remaining: left,
                    dependency,
                };
                CutAdmission::Forward
            }
            None => {
                *self = Self::Fired;
                CutAdmission::Cut {
                    forwarded: remaining,
                    dependency,
                }
            }
        }
    }
}

/// The stall on chosen connections: each stays paused for good, whatever the proxy's own gate says,
/// while every other connection, and every one the proxy accepts later, is forwarded as before.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Stall {
    /// The connections the stall holds, by the order the proxy accepted them, counting from zero.
    held: std::collections::BTreeSet<usize>,
    /// How many connections the proxy had accepted when the stall began.
    accepted_before: usize,
}

/// What holds one forwarded connection: the proxy's own pause gate and a stall that names it. A
/// connection's copies read both where they wait, so either holds the next read or write as soon as
/// a scenario sets it.
#[derive(Clone)]
struct StallGate {
    paused: watch::Receiver<bool>,
    stall: watch::Receiver<Stall>,
    /// The connection's place in the order the proxy accepted them, counting from zero.
    ordinal: usize,
}

impl StallGate {
    /// Whether the connection is held now. Both controls count as read.
    fn held(&mut self) -> bool {
        let paused = *self.paused.borrow_and_update();
        let stalled = self.stall.borrow_and_update().held.contains(&self.ordinal);
        paused || stalled
    }

    /// Waits until either control changes.
    async fn changed(&mut self) -> io::Result<()> {
        nervix_primitives::select! {
            changed = self.paused.changed() => changed.map_err(io::Error::other),
            changed = self.stall.changed() => changed.map_err(io::Error::other),
        }
    }
}

/// One connection the proxy accepted: from which client address, when, and when it ended.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AcceptedConnection {
    pub(crate) accepted_at: Instant,
    pub(crate) peer: SocketAddr,
    /// When the proxy stopped forwarding or holding it, or nothing while it still does.
    pub(crate) ended_at: Option<Instant>,
    /// The ready producer-creation reply was flushed to this client at this instant.
    pub(crate) pulsar_producer_ready_at: Option<Instant>,
    /// The broker's close of a producer was flushed to this client at this instant.
    pub(crate) pulsar_producer_closed_at: Option<Instant>,
}

/// Records when the proxy stops forwarding or holding one accepted connection, however its task
/// ends.
struct ConnectionEnd {
    accepted: watch::Sender<Vec<AcceptedConnection>>,
    ordinal: usize,
}

impl ConnectionEnd {
    fn record_pulsar_producer_ready(&self) {
        let ready_at = Instant::now();
        self.accepted.send_modify(|accepted| {
            if let Some(connection) = accepted.get_mut(self.ordinal) {
                connection.pulsar_producer_ready_at.get_or_insert(ready_at);
            }
        });
    }

    fn record_pulsar_producer_closed(&self) {
        let closed_at = Instant::now();
        self.accepted.send_modify(|accepted| {
            if let Some(connection) = accepted.get_mut(self.ordinal) {
                connection
                    .pulsar_producer_closed_at
                    .get_or_insert(closed_at);
            }
        });
    }
}

/// The protocol and observations of the exact connection this task forwards.
struct ForwardingContext<'a> {
    protocol: ForwardingProtocol,
    local_addr: SocketAddr,
    connection: &'a ConnectionEnd,
    /// The maximum message size a Pulsar handshake announces in place of the broker's, if any.
    announced_max_message_size: watch::Receiver<Option<i32>>,
}

impl Drop for ConnectionEnd {
    fn drop(&mut self) {
        let ended_at = Instant::now();
        self.accepted.send_modify(|accepted| {
            if let Some(connection) = accepted.get_mut(self.ordinal) {
                connection.ended_at = Some(ended_at);
            }
        });
    }
}

/// What ended one connection the proxy forwarded.
#[derive(Debug)]
enum ForwardingEnd {
    /// Both directions ended: a peer closed or failed its side.
    Finished,
    /// The scenario asked the proxy to reset the connections it forwards.
    ResetRequested,
    /// The client wrote a byte past the armed cut, which the proxy did not forward.
    Cut(DependencySide),
    /// The proxy stopped while it still forwarded the connection.
    Stopped,
}

#[derive(Clone, Copy)]
enum ForwardingProtocol {
    Tcp,
    Pulsar,
}

/// What the proxy does with a connection it accepted.
#[derive(Clone)]
enum ProxyTarget {
    /// Forward it to the dependency at `host` and `port`, speaking `protocol`. While the dependency
    /// refuses connections, the proxy keeps trying for `refused_within`, or closes the client's
    /// connection at once where that is absent.
    Dependency {
        host: String,
        port: u16,
        protocol: ForwardingProtocol,
        refused_within: Option<Duration>,
    },
    /// Hold it unanswered until the proxy resets its connections or stops.
    Silent,
}

impl StallableTcpProxy {
    /// A plain TCP proxy whose connections to its clients send through a socket buffer of
    /// `send_buffer` bytes, so that a client that stops reading holds the dependency back after
    /// little more than that, and what the proxy delivered is what the client could take.
    pub(crate) async fn start_with_send_buffer(
        target_host: String,
        target_port: u16,
        send_buffer: u32,
    ) -> io::Result<Self> {
        Self::listen(
            ProxyTarget::Dependency {
                host: target_host,
                port: target_port,
                protocol: ForwardingProtocol::Tcp,
                refused_within: None,
            },
            Some(send_buffer),
        )
        .await
    }

    pub(crate) async fn start(target_host: String, target_port: u16) -> io::Result<Self> {
        Self::listen(
            ProxyTarget::Dependency {
                host: target_host,
                port: target_port,
                protocol: ForwardingProtocol::Tcp,
                refused_within: None,
            },
            None,
        )
        .await
    }

    /// A proxy whose dependency may be restarting: a client it accepts while the dependency
    /// refuses connections waits, up to `refused_within`, until the dependency accepts one, so the
    /// client sees a slow connection rather than one closed before it wrote anything.
    pub(crate) async fn start_waiting_for_dependency(
        target_host: String,
        target_port: u16,
        refused_within: Duration,
    ) -> io::Result<Self> {
        Self::listen(
            ProxyTarget::Dependency {
                host: target_host,
                port: target_port,
                protocol: ForwardingProtocol::Tcp,
                refused_within: Some(refused_within),
            },
            None,
        )
        .await
    }

    /// Topic discovery must keep producer and consumer connections behind the same fault gate.
    pub(crate) async fn start_pulsar(target_host: String, target_port: u16) -> io::Result<Self> {
        Self::listen(
            ProxyTarget::Dependency {
                host: target_host,
                port: target_port,
                protocol: ForwardingProtocol::Pulsar,
                refused_within: None,
            },
            None,
        )
        .await
    }

    /// A loopback endpoint that accepts every connection and never answers on it, as a host whose
    /// service stopped reading: a client completes its TCP handshake and then waits.
    pub(crate) async fn silent() -> io::Result<Self> {
        Self::listen(ProxyTarget::Silent, None).await
    }

    /// A listener on `port`. Connections it accepts keep the send buffer its socket was given,
    /// where the proxy sizes one.
    async fn bind(port: u16, send_buffer: Option<u32>) -> io::Result<TokioTcpListener> {
        let Some(bytes) = send_buffer else {
            return TokioTcpListener::bind((HOST, port)).await;
        };
        let socket = TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket.set_send_buffer_size(bytes)?;
        socket.bind(SocketAddr::new(HOST, port))?;
        socket.listen(LISTEN_BACKLOG)
    }

    async fn listen(target: ProxyTarget, send_buffer: Option<u32>) -> io::Result<Self> {
        let listening_port = next_port()?;
        let listener = match Self::bind(listening_port, send_buffer).await {
            Ok(listener) => listener,
            Err(error) => {
                release_test_ports(&[listening_port]);
                return Err(error);
            }
        };
        let local_addr = SocketAddr::new(HOST, listening_port);
        let (accepted, _) = watch::channel(Vec::new());
        let (paused, paused_rx) = watch::channel(false);
        let (resets, resets_rx) = watch::channel(());
        let (stall, stall_rx) = watch::channel(Stall::default());
        let (cut, _) = watch::channel(CutState::Unarmed);
        let (announced_max_message_size, announced_rx) = watch::channel(None);
        let (delivered, _) = watch::channel(0_u64);
        let cancellation = CancellationToken::new();
        let task_cancellation = cancellation.clone();
        let task_accepted = accepted.clone();
        let task_cut = cut.clone();
        let task_delivered = delivered.clone();
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let incoming = nervix_primitives::select! {
                    _ = task_cancellation.cancelled() => return,
                    incoming = listener.accept() => incoming,
                };
                let Ok((downstream, peer)) = incoming else {
                    return;
                };
                // Only a reset requested after this connection was accepted resets it.
                let mut resets = resets_rx.clone();
                resets.mark_unchanged();
                let connection_cancellation = task_cancellation.child_token();
                let mut ordinal = 0;
                task_accepted.send_modify(|accepted| {
                    ordinal = accepted.len();
                    accepted.push(AcceptedConnection {
                        accepted_at: Instant::now(),
                        peer,
                        ended_at: None,
                        pulsar_producer_ready_at: None,
                        pulsar_producer_closed_at: None,
                    });
                });
                let gate = StallGate {
                    paused: paused_rx.clone(),
                    stall: stall_rx.clone(),
                    ordinal,
                };
                let ended = ConnectionEnd {
                    accepted: task_accepted.clone(),
                    ordinal,
                };
                match target.clone() {
                    ProxyTarget::Dependency {
                        host,
                        port,
                        protocol,
                        refused_within,
                    } => {
                        let cut = task_cut.clone();
                        let delivered = task_delivered.clone();
                        let announced_max_message_size = announced_rx.clone();
                        nervix_primitives::task::spawn(async move {
                            let mut upstream = match connect_dependency(&host, port, refused_within)
                                .await
                            {
                                Ok(upstream) => upstream,
                                Err(error) => {
                                    tracing::info!(
                                        %peer, %host, port, %error,
                                        "stallable endpoint closed a connection it could not forward"
                                    );
                                    return;
                                }
                            };
                            let mut downstream = downstream;
                            let stopped = connection_cancellation.clone();
                            let end = forward_through_stall_gate(
                                &mut downstream,
                                &mut upstream,
                                ForwardingGates {
                                    gate,
                                    resets,
                                    cut,
                                    delivered,
                                    cancellation: connection_cancellation,
                                },
                                ForwardingContext {
                                    protocol,
                                    local_addr,
                                    connection: &ended,
                                    announced_max_message_size,
                                },
                            )
                            .await;
                            tracing::info!(%peer, end = ?end, "stallable endpoint ended a connection");
                            match end {
                                ForwardingEnd::ResetRequested => {
                                    // An abortive close: both peers see the connection reset at
                                    // once instead of an orderly end of stream, and anything still
                                    // buffered is discarded.
                                    downstream.set_zero_linger().discarded(
                                        "a socket that cannot be reset still closes when dropped",
                                    );
                                    upstream.set_zero_linger().discarded(
                                        "a socket that cannot be reset still closes when dropped",
                                    );
                                }
                                ForwardingEnd::Cut(dependency) => {
                                    // The client sees its connection reset in the middle of what
                                    // it writes. The dependency already received the bytes before
                                    // the cut, and nothing the proxy forwarded is discarded.
                                    downstream.set_zero_linger().discarded(
                                        "a socket that cannot be reset still closes when dropped",
                                    );
                                    drop(downstream);
                                    drop(ended);
                                    match dependency {
                                        DependencySide::Ends => {}
                                        DependencySide::StaysOpen => stopped.cancelled().await,
                                    }
                                    drop(upstream);
                                }
                                ForwardingEnd::Stopped => {
                                    // A stopping proxy resets the clients it still serves.
                                    downstream.set_zero_linger().discarded(
                                        "a socket that cannot be reset still closes when dropped",
                                    );
                                }
                                ForwardingEnd::Finished => {}
                            }
                        });
                    }
                    ProxyTarget::Silent => {
                        nervix_primitives::task::spawn(async move {
                            let _ended = ended;
                            hold_unanswered(downstream, resets, connection_cancellation).await;
                        });
                    }
                }
            }
        });
        Ok(Self {
            local_addr,
            accepted,
            paused,
            resets,
            stall,
            cut,
            announced_max_message_size,
            delivered,
            cancellation,
            task,
        })
    }

    /// Every Pulsar handshake the proxy forwards from now on announces `bytes` as the broker's
    /// maximum message size, as a broker whose limit was lowered does, or the broker's own
    /// announcement again where `bytes` is absent. A connection already open keeps what it was
    /// told.
    pub(crate) fn announce_pulsar_max_message_size(&self, bytes: Option<i32>) {
        self.announced_max_message_size.send_replace(bytes);
    }

    /// The bytes the proxy has handed its clients' connections from the dependency so far.
    pub(crate) fn delivered_bytes(&self) -> u64 {
        *self.delivered.borrow()
    }

    /// The loopback address clients connect to.
    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Wait until the proxy has accepted `count` connections.
    pub(crate) async fn accepted_at_least(&self, count: usize) {
        let mut accepted = self.accepted.subscribe();
        accepted
            .wait_for(|accepted| accepted.len() >= count)
            .await
            .discarded("the proxy holds the sender for as long as it can be asked");
    }

    /// Reset the current connections and wait until they ended and a client starts a replacement.
    /// The reset signal alone does not mean the client has observed the disconnected transport.
    pub(crate) async fn reset_and_wait_for_replacement(&self, within: Duration) -> io::Result<()> {
        let mut accepted = self.accepted.subscribe();
        let prior_count = accepted.borrow().len();
        self.reset_connections();
        nervix_primitives::time::timeout(
            within,
            accepted.wait_for(|connections| {
                connections.len() > prior_count
                    && connections[..prior_count]
                        .iter()
                        .all(|connection| connection.ended_at.is_some())
            }),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "the reset connections did not end and begin a replacement within the bound",
            )
        })?
        .map_err(|_| io::Error::other("the proxy ended before a replacement connection"))?;
        Ok(())
    }

    /// Reset the current connections and wait until each of them ended. Nothing a client wrote on
    /// one of them before the reset reaches the dependency afterwards, even once a paused proxy
    /// forwards again.
    pub(crate) async fn reset_and_wait_for_ends(&self, within: Duration) -> io::Result<()> {
        let mut accepted = self.accepted.subscribe();
        let prior_count = accepted.borrow().len();
        self.reset_connections();
        nervix_primitives::time::timeout(
            within,
            accepted.wait_for(|connections| {
                connections[..prior_count]
                    .iter()
                    .all(|connection| connection.ended_at.is_some())
            }),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "the reset connections did not end within the bound",
            )
        })?
        .map_err(|_| io::Error::other("the proxy ended before the reset connections ended"))?;
        Ok(())
    }

    /// When the proxy accepted the connection at `index` in the order it accepted them, counting
    /// from zero, or nothing while it has accepted fewer.
    pub(crate) fn accepted_at(&self, index: usize) -> Option<Instant> {
        let accepted = self.accepted.borrow();
        let connection = accepted.get(index)?;
        Some(connection.accepted_at)
    }

    /// Every connection the proxy accepted, in the order it accepted them.
    pub(crate) fn accepted_connections(&self) -> Vec<AcceptedConnection> {
        self.accepted.borrow().clone()
    }

    pub(crate) fn local_port(&self) -> u16 {
        self.local_addr.port()
    }

    pub(crate) fn set_paused(&self, paused: bool) {
        self.paused.send_replace(paused);
    }

    /// Pause an established Pulsar producer without interrupting its creation.
    pub(crate) async fn pause_pulsar_after_producer_ready(
        &self,
        within: Duration,
    ) -> io::Result<()> {
        let mut accepted = self.accepted.subscribe();
        nervix_primitives::time::timeout(
            within,
            accepted.wait_for(|connections| {
                connections.iter().any(|connection| {
                    connection.ended_at.is_none() && connection.pulsar_producer_ready_at.is_some()
                })
            }),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "no live Pulsar producer creation reply reached its client within {within:?}"
                ),
            )
        })?
        .map_err(io::Error::other)?;
        self.set_paused(true);
        Ok(())
    }

    /// Waits until a broker's close of a producer has reached a client that is still connected.
    pub(crate) async fn pulsar_producer_closed(&self, within: Duration) -> io::Result<()> {
        let mut accepted = self.accepted.subscribe();
        nervix_primitives::time::timeout(
            within,
            accepted.wait_for(|connections| {
                connections.iter().any(|connection| {
                    connection.ended_at.is_none() && connection.pulsar_producer_closed_at.is_some()
                })
            }),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("no close of a Pulsar producer reached its client within {within:?}"),
            )
        })?
        .map_err(io::Error::other)?;
        Ok(())
    }

    /// End a scenario's timed dependency fault while another action runs. The returned future
    /// owns its controls, so the action can borrow the scenario independently.
    pub(crate) fn resume_after(
        &self,
        duration: Duration,
    ) -> impl Future<Output = io::Result<Instant>> + use<> {
        let paused = self.paused.clone();
        let cancellation = self.cancellation.clone();
        async move {
            nervix_primitives::select! {
                _ = cancellation.cancelled() => Err(io::Error::other("TCP proxy stopped before the timed fault ended")),
                _ = sleep(duration) => {
                    let resumed_at = Instant::now();
                    paused.send_replace(false);
                    Ok(resumed_at)
                }
            }
        }
    }

    /// Reset every connection the proxy forwards now, as a dependency that drops its clients
    /// does: each peer sees its connection reset. The proxy keeps listening, so a client that
    /// connects again is forwarded as before.
    pub(crate) fn reset_connections(&self) {
        self.resets.send_replace(());
    }

    /// Stall `held`, the connections chosen by the order the proxy accepted them, for good: neither
    /// direction of a stalled connection moves, so neither peer learns that the other closed it.
    /// Every other connection, and every one the proxy accepts later, is forwarded as before.
    fn stall_connections(
        &self,
        held: std::collections::BTreeSet<usize>,
        accepted_before: usize,
    ) -> usize {
        let count = held.len();
        self.stall.send_modify(|stall| {
            stall.held = held;
            stall.accepted_before = accepted_before;
        });
        count
    }

    /// Stall the connection a Pulsar producer was created on, once its creation reply reached its
    /// client and while that connection is still open, as a broker that stopped answering on it.
    /// Every other connection, such as the one the client looks topics up on, and every one the
    /// proxy accepts later is forwarded as before. Returns how many connections the stall holds.
    pub(crate) async fn stall_pulsar_after_producer_ready(
        &self,
        within: Duration,
    ) -> io::Result<usize> {
        let mut accepted = self.accepted.subscribe();
        nervix_primitives::time::timeout(
            within,
            accepted.wait_for(|connections| {
                connections.iter().any(|connection| {
                    connection.ended_at.is_none() && connection.pulsar_producer_ready_at.is_some()
                })
            }),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "no live Pulsar producer creation reply reached its client within {within:?}"
                ),
            )
        })?
        .map_err(io::Error::other)?;
        let (held, accepted_before) = {
            let accepted = self.accepted.borrow();
            let held = accepted
                .iter()
                .enumerate()
                .filter(|(_, connection)| {
                    connection.ended_at.is_none() && connection.pulsar_producer_ready_at.is_some()
                })
                .map(|(ordinal, _)| ordinal)
                .collect();
            (held, accepted.len())
        };
        Ok(self.stall_connections(held, accepted_before))
    }

    /// Wait until the proxy accepts a connection after the stall began.
    pub(crate) async fn accepted_beyond_stall(&self, within: Duration) -> io::Result<()> {
        let accepted_before = self.stall.borrow().accepted_before;
        nervix_primitives::time::timeout(within, self.accepted_at_least(accepted_before + 1))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "no connection beyond the {accepted_before} accepted before the stall \
                         arrived within {within:?}"
                    ),
                )
            })
    }

    /// Forward `bytes` more bytes clients write, counted across every connection, then cut the
    /// connection that carries the next one: the proxy forwards none of that connection's later
    /// bytes and resets it, as a connection that breaks partway through a transfer, and leaves
    /// `dependency` of its other side. The client never reads what the dependency answers to the
    /// last bytes or to the end of its stream. The cut fires once, and connections opened after it
    /// are forwarded as before.
    pub(crate) fn cut_after(&self, bytes: usize, dependency: DependencySide) {
        self.cut.send_replace(CutState::Armed {
            remaining: bytes,
            dependency,
        });
    }

    /// Wait until the armed cut has ended a connection.
    pub(crate) async fn cut_fired(&self, within: Duration) -> io::Result<()> {
        let mut cut = self.cut.subscribe();
        nervix_primitives::time::timeout(within, cut.wait_for(|state| *state == CutState::Fired))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("no client wrote past the armed cut within {within:?}"),
                )
            })?
            .map_err(|_| io::Error::other("the proxy ended before its cut fired"))?;
        Ok(())
    }
}

/// Connect to the dependency at `host` and `port`. While it refuses connections, try again until
/// `refused_within` passes, where it is set; any other failure ends the attempt at once.
async fn connect_dependency(
    host: &str,
    port: u16,
    refused_within: Option<Duration>,
) -> io::Result<TcpStream> {
    let deadline = refused_within.map(|within| Instant::now() + within);
    loop {
        nervix_primitives::task::consume_budget().await;
        let error = match TcpStream::connect((host, port)).await {
            Ok(upstream) => return Ok(upstream),
            Err(error) => error,
        };
        let Some(deadline) = deadline else {
            return Err(error);
        };
        if error.kind() != io::ErrorKind::ConnectionRefused || Instant::now() >= deadline {
            return Err(error);
        }
        nervix_primitives::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The controls one forwarded connection follows: the pause gate, resets, the armed cut and the
/// proxy's end.
struct ForwardingGates {
    gate: StallGate,
    resets: watch::Receiver<()>,
    cut: watch::Sender<CutState>,
    delivered: watch::Sender<u64>,
    cancellation: CancellationToken,
}

/// Forward one accepted connection in both directions through the stall gate until it ends, a
/// reset is requested or its client writes past the armed cut. A cut ends both directions first, and
/// only then hands the dependency the last bytes before it and, where the cut ends the dependency's
/// side, the end of its stream: no answer to either reaches the client.
async fn forward_through_stall_gate<Downstream, Upstream>(
    downstream: &mut Downstream,
    upstream: &mut Upstream,
    gates: ForwardingGates,
    context: ForwardingContext<'_>,
) -> ForwardingEnd
where
    Downstream: AsyncRead + AsyncWrite + Unpin,
    Upstream: AsyncRead + AsyncWrite + Unpin,
{
    let ForwardingGates {
        gate,
        mut resets,
        cut,
        delivered,
        cancellation,
    } = gates;
    let stopped = cancellation.clone();
    let forwarded = async {
        let copied = {
            let (downstream_read, downstream_write) = tokio::io::split(&mut *downstream);
            let (upstream_read, upstream_write) = tokio::io::split(&mut *upstream);
            let upstream_gate = gate.clone();
            let upstream_cancellation = cancellation.clone();
            // A reached cut is this direction's error, so it ends the other one at once.
            let upstream_copy = async {
                let copied = copy_through_stall_gate(
                    downstream_read,
                    upstream_write,
                    upstream_gate,
                    upstream_cancellation,
                    CopyAccounting {
                        cut: Some(&cut),
                        delivered: None,
                    },
                )
                .await;
                if let Ok(CopyEnd::Cut(reached)) = copied {
                    return Err(reached);
                }
                copied.discarded("a forwarded connection ends with whichever side failed");
                Ok(())
            };
            let downstream_copy = async {
                let copied = match context.protocol {
                    ForwardingProtocol::Tcp => {
                        copy_through_stall_gate(
                            upstream_read,
                            downstream_write,
                            gate,
                            cancellation,
                            CopyAccounting {
                                cut: None,
                                delivered: Some(&delivered),
                            },
                        )
                        .await
                    }
                    ForwardingProtocol::Pulsar => forward_pulsar_responses(
                        upstream_read,
                        downstream_write,
                        gate,
                        cancellation,
                        &context,
                    )
                    .await
                    .map(|()| CopyEnd::Ended),
                };
                copied.discarded("a forwarded connection ends with whichever side failed");
                Ok(())
            };
            tokio::try_join!(upstream_copy, downstream_copy)
        };
        let Err(ReachedCut {
            last_bytes,
            dependency,
        }) = copied
        else {
            return ForwardingEnd::Finished;
        };
        let handed_over = async {
            upstream.write_all(&last_bytes).await?;
            match dependency {
                // The dependency reads every forwarded byte, then the end of the stream.
                DependencySide::Ends => upstream.shutdown().await,
                DependencySide::StaysOpen => Ok(()),
            }
        };
        handed_over
            .await
            .discarded("a dependency that closed its side takes nothing more");
        ForwardingEnd::Cut(dependency)
    };
    nervix_primitives::select! {
        biased;
        _ = stopped.cancelled() => ForwardingEnd::Stopped,
        end = forwarded => end,
        requested = resets.changed() => match requested {
            Ok(()) => ForwardingEnd::ResetRequested,
            Err(_) => ForwardingEnd::Stopped,
        },
    }
}

/// How one direction of a forwarded connection stopped copying.
#[derive(Debug)]
enum CopyEnd {
    /// Its reader ended or the proxy stopped.
    Ended,
    /// The client wrote a byte past the armed cut, which was not forwarded.
    Cut(ReachedCut),
}

/// Where the client's direction stopped at the armed cut.
#[derive(Debug)]
struct ReachedCut {
    /// The bytes before the cut that this direction read last, which it did not forward.
    last_bytes: Vec<u8>,
    /// What the cut leaves of the dependency's side.
    dependency: DependencySide,
}

/// Hold one connection a silent proxy accepted, reading nothing and writing nothing, until a reset
/// is requested or the proxy stops.
async fn hold_unanswered(
    downstream: TcpStream,
    mut resets: watch::Receiver<()>,
    cancellation: CancellationToken,
) {
    nervix_primitives::select! {
        _ = cancellation.cancelled() => {}
        requested = resets.changed() => {
            if requested.is_ok() {
                // The same abortive close a forwarded connection gets.
                downstream
                    .set_zero_linger()
                    .discarded("a socket that cannot be reset still closes when dropped");
            }
        }
    }
}

impl Drop for StallableTcpProxy {
    fn drop(&mut self) {
        self.cancellation.cancel();
        self.task.abort();
        // A scenario drops its endpoints once the clients they served have stopped, so nothing
        // dials the port any more. A port zero draw never lands on a port a listener still holds,
        // so the pool may hand it on before the aborted listener has closed.
        release_test_ports(&[self.local_addr.port()]);
    }
}

/// What one direction of a forwarded connection counts as it copies.
struct CopyAccounting<'a> {
    /// The armed cut the client's bytes count toward, in the client-to-dependency direction.
    cut: Option<&'a watch::Sender<CutState>>,
    /// The bytes handed to the client, in the dependency-to-client direction.
    delivered: Option<&'a watch::Sender<u64>>,
}

/// Copy one direction of a forwarded connection. Only the client's direction passes `cut`, so
/// only bytes a client writes count against an armed cut.
async fn copy_through_stall_gate<Reader, Writer>(
    mut reader: Reader,
    mut writer: Writer,
    mut gate: StallGate,
    cancellation: CancellationToken,
    accounting: CopyAccounting<'_>,
) -> io::Result<CopyEnd>
where
    Reader: AsyncRead + Unpin,
    Writer: AsyncWrite + Unpin,
{
    let mut buffer = vec![0_u8; 16 * 1024];
    loop {
        nervix_primitives::task::consume_budget().await;
        wait_for_proxy_resume(&mut gate, &cancellation).await?;
        let read = nervix_primitives::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(CopyEnd::Ended),
            changed = gate.changed() => {
                changed?;
                continue;
            }
            read = reader.read(&mut buffer) => read?,
        };
        if read == 0 {
            writer.shutdown().await?;
            return Ok(CopyEnd::Ended);
        }
        wait_for_proxy_resume(&mut gate, &cancellation).await?;
        let mut admission = CutAdmission::Forward;
        if let Some(cut) = accounting.cut {
            cut.send_if_modified(|state| {
                let before = *state;
                admission = state.admit(read);
                *state != before
            });
        }
        match admission {
            CutAdmission::Forward => {
                writer.write_all(&buffer[..read]).await?;
                if let Some(delivered) = accounting.delivered {
                    let read = u64::try_from(read).assured("a 16 KiB read fits u64");
                    delivered.send_modify(|bytes| {
                        *bytes = bytes
                            .checked_add(read)
                            .assured("a test forwards far fewer than 2^64 bytes");
                    });
                }
            }
            CutAdmission::Cut {
                forwarded,
                dependency,
            } => {
                buffer.truncate(forwarded);
                return Ok(CopyEnd::Cut(ReachedCut {
                    last_bytes: buffer,
                    dependency,
                }));
            }
        }
    }
}

/// Preserve Pulsar frames while advertising this forwarder in topic lookup responses. An opaque
/// bootstrap proxy would let the client's discovered connection bypass the scenario's fault. A
/// handshake announces the maximum message size the scenario set, where it set one.
async fn forward_pulsar_responses<Reader, Writer>(
    reader: Reader,
    writer: Writer,
    mut gate: StallGate,
    cancellation: CancellationToken,
    context: &ForwardingContext<'_>,
) -> io::Result<()>
where
    Reader: AsyncRead + Unpin,
    Writer: AsyncWrite + Unpin,
{
    let mut reader = FramedRead::new(reader, PulsarCodec::default());
    let mut writer = FramedWrite::new(writer, PulsarCodec::default());
    loop {
        nervix_primitives::task::consume_budget().await;
        wait_for_proxy_resume(&mut gate, &cancellation).await?;
        let message = nervix_primitives::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(()),
            changed = gate.changed() => {
                changed?;
                continue;
            }
            message = reader.next() => message,
        };
        let Some(message) = message else {
            return writer.close().await.map_err(io::Error::other);
        };
        let mut message = message.map_err(io::Error::other)?;
        if let Some(lookup) = &mut message.command.lookup_topic_response {
            lookup.broker_service_url = Some(format!("pulsar://{}", context.local_addr));
        }
        if let Some(connected) = &mut message.command.connected
            && let Some(bytes) = *context.announced_max_message_size.borrow()
        {
            connected.max_message_size = Some(bytes);
        }
        let producer_ready = message
            .command
            .producer_success
            .as_ref()
            .is_some_and(|reply| reply.producer_ready.unwrap_or(true));
        let producer_closed = message.command.close_producer.is_some();
        wait_for_proxy_resume(&mut gate, &cancellation).await?;
        writer.send(message).await.map_err(io::Error::other)?;
        if producer_ready {
            context.connection.record_pulsar_producer_ready();
        }
        if producer_closed {
            context.connection.record_pulsar_producer_closed();
        }
    }
}

async fn wait_for_proxy_resume(
    gate: &mut StallGate,
    cancellation: &CancellationToken,
) -> io::Result<()> {
    while gate.held() {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            _ = cancellation.cancelled() => return Err(io::Error::other("TCP proxy stopped")),
            changed = gate.changed() => changed?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod cut_answer_tests {
    //! Layer: test harness.
    //! Owns: the regression for an answer the cut itself draws from a dependency.
    //! Depends on: the forwarding of one connection, over streams in memory.
    //! Must not know: sockets, Nervix or any protocol a connection carries.

    /// A dependency can answer what the cut does to it, the last bytes it gets and the end of its
    /// stream, before the proxy's thread runs again and ends the client's connection. This one
    /// always does. Its client must read none of it: the connection broke in the middle of what the
    /// client wrote, so whether the dependency took it is unknown.
    #[nervix_primitives::test]
    async fn a_client_never_reads_what_the_cut_draws_from_its_dependency() {
        use std::{
            pin::Pin,
            task::{Context, Poll, Waker},
        };

        use tokio::io::ReadBuf;

        use super::*;

        /// Answers every write and the end of its stream at once, and keeps what it saw of both.
        #[derive(Default)]
        struct PromptDependency {
            read: Vec<u8>,
            ended: bool,
            unread_answers: Vec<u8>,
            answers_awaited: Option<Waker>,
        }

        impl PromptDependency {
            fn answer(&mut self, answer: &[u8]) {
                self.unread_answers.extend_from_slice(answer);
                if let Some(reader) = self.answers_awaited.take() {
                    reader.wake();
                }
            }
        }

        impl AsyncWrite for PromptDependency {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                bytes: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.read.extend_from_slice(bytes);
                self.answer(b"[an answer to these bytes]");
                Poll::Ready(Ok(bytes.len()))
            }

            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                self.ended = true;
                self.answer(b"[an answer to a request that ended early]");
                Poll::Ready(Ok(()))
            }
        }

        impl AsyncRead for PromptDependency {
            fn poll_read(
                mut self: Pin<&mut Self>,
                context: &mut Context<'_>,
                buffer: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                if self.unread_answers.is_empty() {
                    self.answers_awaited = Some(context.waker().clone());
                    return Poll::Pending;
                }
                buffer.put_slice(&std::mem::take(&mut self.unread_answers));
                Poll::Ready(Ok(()))
            }
        }

        for dependency in [DependencySide::Ends, DependencySide::StaysOpen] {
            nervix_primitives::task::consume_budget().await;
            let (mut client, mut downstream) = tokio::io::duplex(1024);
            client
                .write_all(b"abcdefg")
                .await
                .assured("the stream holds far more than seven bytes");
            let mut upstream = PromptDependency::default();
            let (_paused, paused) = watch::channel(false);
            let (_stall, stall) = watch::channel(Stall::default());
            let (_resets, resets) = watch::channel(());
            let (cut, _) = watch::channel(CutState::Armed {
                remaining: 5,
                dependency,
            });
            let (delivered, _) = watch::channel(0);
            let (_announced, announced_max_message_size) = watch::channel(None);
            let (accepted, _) = watch::channel(Vec::new());

            let end = forward_through_stall_gate(
                &mut downstream,
                &mut upstream,
                ForwardingGates {
                    gate: StallGate {
                        paused,
                        stall,
                        ordinal: 0,
                    },
                    resets,
                    cut,
                    delivered,
                    cancellation: CancellationToken::new(),
                },
                ForwardingContext {
                    protocol: ForwardingProtocol::Tcp,
                    local_addr: SocketAddr::new(HOST, 0),
                    connection: &ConnectionEnd {
                        accepted,
                        ordinal: 0,
                    },
                    announced_max_message_size,
                },
            )
            .await;

            assert!(
                matches!(end, ForwardingEnd::Cut(left) if left == dependency),
                "the cut that leaves {dependency:?} ended the connection as {end:?}"
            );
            assert_eq!(
                upstream.read, b"abcde",
                "the dependency got the bytes before the cut"
            );
            assert_eq!(upstream.ended, dependency == DependencySide::Ends);
            drop(downstream);
            let mut answers = String::new();
            client
                .read_to_string(&mut answers)
                .await
                .assured("a stream in memory ends once its other side is dropped");
            assert_eq!(
                answers, "",
                "the client read an answer the cut drew ({dependency:?})"
            );
        }
    }
}
