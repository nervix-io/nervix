//! A NATS endpoint a scenario stands in front of the NATS server it shares with other scenarios.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** One loopback listener, the connections it forwards to the server, the NATS protocol
//!   framing of what a client sends through it, whether it forwards, holds or refuses them, how
//!   many it forwarded and how many it refused, and the message or updated `INFO` it sends a
//!   client on the scenario's request.
//! - **Depends on.** Tokio's TCP sockets and I/O traits, and the boundary's tasks, timers,
//!   cancellation and watch channel.
//! - **Must not know.** Nervix, or what a client sends beyond its protocol operation and its size.
//!
//! The endpoint takes the server away from the clients that connect through it without touching
//! the server the other scenarios share. Going down ends every connection it forwards and refuses
//! new ones, as a server that stopped, and counts each connection it refuses, so a scenario knows a
//! client found it down. Holding stops reading what each client sends once it forwarded a number of
//! publishes, as a server that stopped reading, while everything the server sends still reaches the
//! client: the client keeps the answers to what was forwarded, and what it sends after them backs
//! up in its own buffers.
//!
//! The endpoint can also send each client connected through it one message larger than the client
//! takes, as a server whose message exceeds the client's receive limit, or an updated `INFO`: the
//! greeting the client saw with another `max_payload`, as a server that announces a new limit on
//! an open connection. It writes either between two of the server's reads, so it is used only
//! while the server sends nothing, as when every publish the endpoint forwarded has its answer.

use std::{future::Future, io, net::SocketAddr, time::Duration};

use meticulous::OptionExt as _;
use nervix_primitives::{
    net::{TcpListener, TcpSocket, TcpStream},
    sync::{CancellationToken, watch},
    task::JoinHandle,
    time::{Instant, sleep},
};
use nervix_recovery::Discarded as _;
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};

/// Bounds one operation line. Greetings and connects in these scenarios are a few hundred bytes.
const MAX_OPERATION_LINE: u64 = 64 * 1024;

/// A controlled endpoint serves at most the scenario's few NATS clients at once.
const CONTROLLED_LISTEN_BACKLOG: u32 = 128;

/// What the endpoint does with the connections clients open through it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NatsEndpointMode {
    /// Every connection is forwarded in both directions.
    Forwarding,
    /// New connections see this `max_payload` in the broker's greeting.
    ForwardingWithMaxPayload { bytes: u32 },
    /// Each connection forwards what its client sends until it forwarded `publishes` publishes
    /// after the endpoint entered this mode, and then stops reading from its client.
    HoldingAfter { publishes: usize },
    /// Forward each publish but discard server replies after the next one, until forwarding resumes.
    DroppingRepliesAfterNextPublish,
    /// Every connection is ended and every new one refused.
    Down,
}

/// What the endpoint sends each connected client beside what the server sends it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NatsInjection {
    /// One `MSG` frame of this many payload bytes, on a subject no client subscribes to.
    Message { bytes: usize },
    /// An updated `INFO`: the greeting the client saw, announcing this `max_payload`.
    Info { max_payload: u32 },
}

/// Observations of data publishes and the server replies this endpoint discards.
#[derive(Clone)]
struct NatsPublicationObservations {
    forwarded: watch::Sender<u64>,
    discarded: watch::Sender<u64>,
}

/// What each connection the endpoint forwards follows from the scenario and reports back to it.
struct NatsConnectionChannels {
    mode: watch::Receiver<NatsEndpointMode>,
    held: watch::Sender<u64>,
    publication: NatsPublicationObservations,
    injections: watch::Sender<Option<NatsInjection>>,
}

/// What the endpoint counts of the connections clients open through it.
struct NatsConnectionCounts {
    /// Connections the endpoint forwarded to the server.
    accepted: watch::Sender<u64>,
    /// Connections the endpoint refused while it was down.
    refused: watch::Sender<u64>,
}

/// A listener that forwards every client connection to one NATS server unless the scenario holds
/// what clients send or takes the endpoint down.
#[derive(Debug)]
pub(crate) struct NatsEndpoint {
    local_addr: SocketAddr,
    mode: watch::Sender<NatsEndpointMode>,
    /// How many connections the endpoint forwarded to the server.
    accepted: watch::Sender<u64>,
    /// How many connections the endpoint refused while it was down.
    refused: watch::Sender<u64>,
    /// Publishes this endpoint has read but is holding instead of forwarding.
    held: watch::Sender<u64>,
    /// Data publishes forwarded to the server through this endpoint, excluding JetStream API requests.
    forwarded: watch::Sender<u64>,
    /// Server response chunks discarded after a data publish.
    discarded: watch::Sender<u64>,
    /// What the endpoint last asked each connected client's connection to send its client; every
    /// request reaches the connections open at that moment.
    injections: watch::Sender<Option<NatsInjection>>,
    /// Cancelled to end every connection the endpoint forwards, when the endpoint stops.
    connections: CancellationToken,
    listener: JoinHandle<()>,
}

impl NatsEndpoint {
    /// Listens on a loopback port and forwards every connection it accepts to `server`.
    /// A bounded receive window makes a held publish backpressure the client's socket before the
    /// scenario replaces its connection. Other scenarios keep the ordinary listener.
    pub(crate) async fn start(server: SocketAddr, receive_window: Option<u32>) -> io::Result<Self> {
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let listener = match receive_window {
            Some(bytes) => {
                let socket = TcpSocket::new_v4()?;
                socket.set_recv_buffer_size(bytes)?;
                socket.bind(address)?;
                socket.listen(CONTROLLED_LISTEN_BACKLOG)?
            }
            None => TcpListener::bind(address).await?,
        };
        let local_addr = listener.local_addr()?;
        let (mode, observed) = watch::channel(NatsEndpointMode::Forwarding);
        let (accepted, _) = watch::channel(0_u64);
        let (refused, _) = watch::channel(0_u64);
        let (held, _) = watch::channel(0_u64);
        let (forwarded, _) = watch::channel(0_u64);
        let (discarded, _) = watch::channel(0_u64);
        let (injections, _) = watch::channel(None);
        let connections = CancellationToken::new();
        let listener = nervix_primitives::task::spawn(Self::accept(
            listener,
            server,
            NatsConnectionChannels {
                mode: observed,
                held: held.clone(),
                publication: NatsPublicationObservations {
                    forwarded: forwarded.clone(),
                    discarded: discarded.clone(),
                },
                injections: injections.clone(),
            },
            NatsConnectionCounts {
                accepted: accepted.clone(),
                refused: refused.clone(),
            },
            connections.clone(),
        ));
        Ok(Self {
            local_addr,
            mode,
            accepted,
            refused,
            held,
            forwarded,
            discarded,
            injections,
            connections,
            listener,
        })
    }

    /// The loopback port clients connect to instead of the server's.
    pub(crate) fn local_port(&self) -> u16 {
        self.local_addr.port()
    }

    /// Forwards everything clients send from now on, and accepts new connections again.
    pub(crate) fn forward_everything(&self) {
        self.mode.send_replace(NatsEndpointMode::Forwarding);
    }

    /// Restores forwarding and replaces the limit the server advertises on each new connection.
    pub(crate) fn forward_with_max_payload(&self, bytes: u32) {
        self.mode
            .send_replace(NatsEndpointMode::ForwardingWithMaxPayload { bytes });
    }

    /// Lets each connection forward `publishes` more publishes from its client, and then stops
    /// reading what that client sends.
    pub(crate) fn hold_after(&self, publishes: usize) {
        self.mode
            .send_replace(NatsEndpointMode::HoldingAfter { publishes });
    }

    /// Lose the next publish's PubAck while still letting the stream store its message.
    pub(crate) fn drop_replies_after_next_publish(&self) {
        self.mode
            .send_replace(NatsEndpointMode::DroppingRepliesAfterNextPublish);
    }

    pub(crate) async fn forwarded_publishes_at_least(&self, count: u64) {
        let mut forwarded = self.forwarded.subscribe();
        forwarded
            .wait_for(|forwarded| *forwarded >= count)
            .await
            .discarded("the endpoint retains its forwarded-publish observation sender");
    }

    pub(crate) async fn discarded_reply(&self) {
        let mut discarded = self.discarded.subscribe();
        discarded
            .wait_for(|discarded| *discarded > 0)
            .await
            .discarded("the endpoint retains its discarded-reply observation sender");
    }

    /// Sends each client connected now one message of `bytes` bytes on a subject it does not
    /// subscribe to, beside what the server sends it, so a client that takes fewer bytes in one
    /// message refuses it.
    pub(crate) fn send_each_client_a_message(&self, bytes: usize) {
        self.injections
            .send_replace(Some(NatsInjection::Message { bytes }));
    }

    /// Sends each client connected now an updated `INFO`, the greeting it saw announcing a
    /// `max_payload` of `bytes`, as a server that announces a new limit on an open connection.
    pub(crate) fn send_each_client_an_info(&self, bytes: u32) {
        self.injections
            .send_replace(Some(NatsInjection::Info { max_payload: bytes }));
    }

    /// How many connections the endpoint has forwarded to the server so far.
    pub(crate) fn accepted(&self) -> u64 {
        *self.accepted.borrow()
    }

    /// Waits until the endpoint has forwarded `count` connections to the server.
    pub(crate) async fn accepted_at_least(&self, count: u64) {
        let mut accepted = self.accepted.subscribe();
        accepted
            .wait_for(|accepted| *accepted >= count)
            .await
            .discarded("the endpoint retains its accepted-connection observation sender");
    }

    /// Ends every connection the endpoint forwards and refuses new ones until it forwards again.
    pub(crate) fn go_down(&self) {
        self.mode.send_replace(NatsEndpointMode::Down);
    }

    /// Waits until the endpoint has refused `count` connections while it was down.
    pub(crate) async fn refused_at_least(&self, count: u64) {
        let mut refused = self.refused.subscribe();
        refused
            .wait_for(|refused| *refused >= count)
            .await
            .discarded("the endpoint holds the sender for as long as it can be asked");
    }

    /// Waits for a publish that the endpoint has stopped reading behind.
    pub(crate) async fn holding_a_publish(&self) {
        let mut held = self.held.subscribe();
        held.wait_for(|held| *held > 0)
            .await
            .discarded("the endpoint retains its held-publish observation sender");
    }

    /// Ends the active connections, waits for a refused reconnection, and forwards again.
    pub(crate) fn reconnect_after_loss(&self) -> impl Future<Output = Instant> + use<> {
        let mode = self.mode.clone();
        let mut refused = self.refused.subscribe();
        let before = *refused.borrow_and_update();
        async move {
            mode.send_replace(NatsEndpointMode::Down);
            refused
                .wait_for(|refused| *refused > before)
                .await
                .discarded("the endpoint retains its reconnection observation sender");
            let forwarding_at = Instant::now();
            mode.send_replace(NatsEndpointMode::Forwarding);
            forwarding_at
        }
    }

    /// Forwards everything clients send once `delay` has passed, and answers when it started to.
    /// The returned future owns its control, so the action it runs beside can borrow the scenario.
    pub(crate) fn forward_everything_after(
        &self,
        delay: Duration,
    ) -> impl Future<Output = Instant> + use<> {
        let mode = self.mode.clone();
        async move {
            sleep(delay).await;
            let forwarding_at = Instant::now();
            mode.send_replace(NatsEndpointMode::Forwarding);
            forwarding_at
        }
    }

    async fn accept(
        listener: TcpListener,
        server: SocketAddr,
        channels: NatsConnectionChannels,
        counts: NatsConnectionCounts,
        connections: CancellationToken,
    ) {
        let NatsConnectionChannels {
            mode,
            held,
            publication,
            injections,
        } = channels;
        let NatsConnectionCounts { accepted, refused } = counts;
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            // A server that is down refuses the connection: the client sees it end before the
            // server greets it.
            if *mode.borrow() == NatsEndpointMode::Down {
                drop(client);
                refused.send_modify(|refused| {
                    *refused = refused
                        .checked_add(1)
                        .assured("a scenario connects to one endpoint far fewer than 2^64 times");
                });
                continue;
            }
            accepted.send_modify(|accepted| {
                *accepted = accepted
                    .checked_add(1)
                    .assured("a scenario connects to one endpoint far fewer than 2^64 times");
            });
            nervix_primitives::task::spawn(Self::forward(
                client,
                server,
                mode.clone(),
                held.clone(),
                publication.clone(),
                injections.subscribe(),
                connections.clone(),
            ));
        }
    }

    /// Carries one connection to `server` until either side ends it, the endpoint goes down or the
    /// endpoint stops. Dropping both sockets then ends the connection for the client and the
    /// server alike.
    async fn forward(
        client: TcpStream,
        server: SocketAddr,
        mode: watch::Receiver<NatsEndpointMode>,
        held: watch::Sender<u64>,
        publication: NatsPublicationObservations,
        injections: watch::Receiver<Option<NatsInjection>>,
        stopped: CancellationToken,
    ) {
        let NatsPublicationObservations {
            forwarded,
            discarded,
        } = publication;
        let Ok(server) = TcpStream::connect(server).await else {
            return;
        };
        let (client_read, mut client_write) = client.into_split();
        let (mut server_read, mut server_write) = server.into_split();
        let mut client_read = BufReader::new(client_read);
        let mut down = mode.clone();
        let (drop_replies, dropping) = watch::channel(false);
        nervix_primitives::select! {
            _ = stopped.cancelled() => {}
            _ = down.wait_for(|mode| *mode == NatsEndpointMode::Down) => {}
            _ = Self::forward_client_frames(&mut client_read, &mut server_write, mode.clone(), held, forwarded, drop_replies) => {}
            _ = Self::forward_server_bytes(&mut server_read, &mut client_write, mode, dropping, discarded, injections) => {}
        }
    }

    /// Forward server bytes unless a publish was forwarded under the reply-loss mode.
    async fn forward_server_bytes(
        server: &mut (impl tokio::io::AsyncRead + Unpin),
        client: &mut (impl AsyncWrite + Unpin),
        mode: watch::Receiver<NatsEndpointMode>,
        dropping: watch::Receiver<bool>,
        discarded: watch::Sender<u64>,
        mut injections: watch::Receiver<Option<NatsInjection>>,
    ) -> io::Result<()> {
        let mut server = BufReader::new(server);
        let greeting_mode = *mode.borrow();
        let greeting = Self::forward_greeting(&mut server, client, greeting_mode).await?;
        let mut bytes = [0_u8; 16 * 1024];
        loop {
            nervix_primitives::task::consume_budget().await;
            let read = nervix_primitives::select! {
                read = server.read(&mut bytes) => read?,
                sent = injections.changed() => {
                    sent.map_err(io::Error::other)?;
                    let injection = *injections.borrow_and_update();
                    match injection {
                        Some(NatsInjection::Message { bytes }) => {
                            Self::send_message(client, bytes).await?;
                        }
                        Some(NatsInjection::Info { max_payload }) => {
                            let mut info = greeting.clone();
                            info.insert("max_payload".to_owned(), max_payload.into());
                            Self::send_info(client, &info).await?;
                        }
                        None => {}
                    }
                    continue;
                }
            };
            if read == 0 {
                return client.shutdown().await;
            }
            if *mode.borrow() == NatsEndpointMode::DroppingRepliesAfterNextPublish
                && *dropping.borrow()
            {
                discarded.send_modify(|count| {
                    *count = count
                        .checked_add(1)
                        .assured("a scenario discards far fewer than 2^64 replies");
                });
                continue;
            }
            client.write_all(&bytes[..read]).await?;
        }
    }

    /// Writes one whole `MSG` frame of `size` payload bytes on a subject no client subscribes to.
    async fn send_message(client: &mut (impl AsyncWrite + Unpin), size: usize) -> io::Result<()> {
        let mut frame = format!("MSG _ENDPOINT.unsubscribed 1 {size}\r\n").into_bytes();
        frame.resize(
            frame.len().checked_add(size).ok_or_else(|| {
                io::Error::other("a scenario's message is longer than memory can hold")
            })?,
            b'x',
        );
        frame.extend_from_slice(b"\r\n");
        client.write_all(&frame).await
    }

    /// Forwards the server's `INFO` greeting and returns the greeting the client saw, which an
    /// updated `INFO` repeats. Under [`NatsEndpointMode::ForwardingWithMaxPayload`] the greeting
    /// advertises that limit, while the server still sends ordinary messages at its real one;
    /// otherwise the client receives the server's own bytes.
    async fn forward_greeting(
        server: &mut (impl AsyncBufRead + Unpin),
        client: &mut (impl AsyncWrite + Unpin),
        mode: NatsEndpointMode,
    ) -> io::Result<serde_json::Map<String, serde_json::Value>> {
        let mut greeting = Vec::new();
        server
            .take(MAX_OPERATION_LINE)
            .read_until(b'\n', &mut greeting)
            .await?;
        let json = greeting
            .strip_prefix(b"INFO ")
            .and_then(|line| line.strip_suffix(b"\r\n"))
            .ok_or_else(|| io::Error::other("NATS did not send a complete INFO greeting"))?;
        let mut info: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(json).map_err(io::Error::other)?;
        match mode {
            NatsEndpointMode::ForwardingWithMaxPayload { bytes } => {
                info.insert("max_payload".to_owned(), bytes.into());
                Self::send_info(client, &info).await?;
            }
            NatsEndpointMode::Forwarding
            | NatsEndpointMode::HoldingAfter { .. }
            | NatsEndpointMode::DroppingRepliesAfterNextPublish
            | NatsEndpointMode::Down => client.write_all(&greeting).await?,
        }
        Ok(info)
    }

    /// Writes one `INFO` operation carrying `info`.
    async fn send_info(
        client: &mut (impl AsyncWrite + Unpin),
        info: &serde_json::Map<String, serde_json::Value>,
    ) -> io::Result<()> {
        let info = serde_json::to_string(info).map_err(io::Error::other)?;
        client
            .write_all(format!("INFO {info}\r\n").as_bytes())
            .await
    }

    /// Forwards what a client sends one whole frame at a time. While the endpoint holds what the
    /// client sends, the publish it read last waits in the endpoint and nothing more is read from
    /// the client, so what the client sends after it backs up in the client's own buffers.
    async fn forward_client_frames(
        client: &mut (impl AsyncBufRead + Unpin),
        server: &mut (impl AsyncWrite + Unpin),
        mut mode: watch::Receiver<NatsEndpointMode>,
        held: watch::Sender<u64>,
        forwarded: watch::Sender<u64>,
        drop_replies: watch::Sender<bool>,
    ) -> io::Result<()> {
        let mut publishes_since_mode_change = 0_usize;
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(frame) = ClientFrame::read(client).await? else {
                return server.shutdown().await;
            };
            // A frame read before the mode changed is held to the mode it is forwarded under.
            let mut announced_hold = false;
            loop {
                nervix_primitives::task::consume_budget().await;
                if mode.has_changed().map_err(io::Error::other)? {
                    publishes_since_mode_change = 0;
                }
                let current = *mode.borrow_and_update();
                let may_forward = match current {
                    NatsEndpointMode::Forwarding
                    | NatsEndpointMode::ForwardingWithMaxPayload { .. } => true,
                    NatsEndpointMode::HoldingAfter { publishes } => {
                        !frame.is_publish || publishes_since_mode_change < publishes
                    }
                    NatsEndpointMode::DroppingRepliesAfterNextPublish => true,
                    // The connection's task ends the connection itself.
                    NatsEndpointMode::Down => false,
                };
                if may_forward {
                    break;
                }
                if frame.is_publish && !announced_hold {
                    held.send_modify(|held| {
                        *held = held
                            .checked_add(1)
                            .assured("a scenario holds far fewer than 2^64 NATS publishes");
                    });
                    announced_hold = true;
                }
                mode.changed().await.map_err(io::Error::other)?;
            }
            if frame.is_data_publish()
                && *mode.borrow() == NatsEndpointMode::DroppingRepliesAfterNextPublish
            {
                drop_replies.send_replace(true);
            }
            server.write_all(&frame.bytes).await?;
            if frame.is_publish {
                if frame.is_data_publish() {
                    forwarded.send_modify(|count| {
                        *count = count
                            .checked_add(1)
                            .assured("a scenario forwards far fewer than 2^64 publishes");
                    });
                }
                publishes_since_mode_change =
                    publishes_since_mode_change.checked_add(1).ok_or_else(|| {
                        io::Error::other("a connection forwarded more publishes than usize counts")
                    })?;
            }
        }
    }
}

impl Drop for NatsEndpoint {
    fn drop(&mut self) {
        self.listener.abort();
        self.connections.cancel();
    }
}

/// One whole frame a NATS client sends: its operation line and, for a publish, the message that
/// line announces.
struct ClientFrame {
    bytes: Vec<u8>,
    is_publish: bool,
    subject: Option<String>,
}

impl ClientFrame {
    fn is_data_publish(&self) -> bool {
        self.subject
            .as_deref()
            .is_some_and(|subject| !subject.starts_with("$JS.API."))
    }

    /// Reads the next frame, or none when the stream ends before another one begins.
    async fn read(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<Option<Self>> {
        let mut bytes = Vec::new();
        let line_bytes = (&mut *reader)
            .take(MAX_OPERATION_LINE)
            .read_until(b'\n', &mut bytes)
            .await?;
        if line_bytes == 0 {
            return Ok(None);
        }
        if bytes.last() != Some(&b'\n') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a NATS operation line ended without its line feed",
            ));
        }
        let line = String::from_utf8_lossy(&bytes).into_owned();
        let mut tokens = line.split_whitespace();
        let operation = tokens.next().unwrap_or_default().to_ascii_uppercase();
        // `PUB <subject> [reply-to] <size>` and `HPUB <subject> [reply-to] <header size> <size>`
        // both end with the size of what follows the line, before its own line feed.
        let is_publish = matches!(operation.as_str(), "PUB" | "HPUB");
        let subject = if is_publish {
            tokens.next().map(str::to_owned)
        } else {
            None
        };
        if is_publish {
            let Some(size) = tokens.last() else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("a NATS publish line names no message size: {line:?}"),
                ));
            };
            let size = size.parse::<usize>().map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("a NATS publish line names no valid message size: {line:?}: {error}"),
                )
            })?;
            let message_bytes = size.checked_add(2).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a NATS message is longer than memory can hold",
                )
            })?;
            let line_end = bytes.len();
            let frame_bytes = line_end.checked_add(message_bytes).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a NATS frame is longer than memory can hold",
                )
            })?;
            bytes.resize(frame_bytes, 0);
            reader.read_exact(&mut bytes[line_end..]).await?;
        }
        Ok(Some(Self {
            bytes,
            is_publish,
            subject,
        }))
    }
}
