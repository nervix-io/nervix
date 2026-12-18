//! Outside the layer order: the steps that drive a node's ZeroMQ sockets with a scripted peer.
//!
//! - **Owns.** Raw TCP peers that write the exact ZMTP bytes a hostile peer sends: a pusher that,
//!   once its handshake is done, announces a message larger than the ingestor's client admits,
//!   sends a second `READY`, an empty command or thousands of empty frames in one write, and a
//!   listener on the emission endpoint whose handshake answers with a `READY` larger than the
//!   emitter's client admits or with an empty command. Watching whether the node closes those
//!   connections. Well-behaved peers that the ZeroMQ driver runs and that hold connections to a
//!   node's listening sockets: pushers on the ingest endpoint, and a puller on the emission
//!   endpoint that connects again whenever it loses its connection. A raw connection beyond a
//!   listening socket's `max_connections`, which the node closes before it sends anything. A raw
//!   connection that never sends its greeting, which the node closes once the client's
//!   `handshake_timeout_ms` has passed, and a raw connection that receives the node's greeting
//!   once a listening socket has a place for it. A PULL
//!   peer that sends the PING commands of ZMTP 3.1 heartbeats, as libzmq does once
//!   `ZMQ_HEARTBEAT_IVL` is set, connecting to the emission endpoint or listening on it, and
//!   watching whether the node keeps its connection while it receives the node's records.
//! - **Depends on.** The scenario's ZeroMQ ingest and emission addresses, loopback TCP, Tokio's
//!   I/O traits and the ZeroMQ driver's sockets.
//! - **Must not know.** The ZeroMQ driver's decoder, or how an ingestor or emitter runs.
//!
//! The driver never writes a frame header without the frame behind it, so only bytes written here
//! can announce a frame that never comes. They are exact test inputs, outside every product build.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the scripted ZeroMQ peer scenario steps")
)]

use nervix_primitives::{
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::watch,
    time::{interval_at, sleep, timeout},
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use zeromq::{PullSocket, PushSocket, Socket as _, SocketEvent, SocketRecv as _, SocketSend as _};

use super::*;

/// The bytes of a ZMTP 3.0 greeting, which RFC 23 fixes.
const GREETING_BYTES: usize = 64;

/// The flags of a short command frame (RFC 23: bit 2 marks a command, and a clear bit 1 says its
/// length takes one byte).
const SHORT_COMMAND_FLAGS: u8 = 0b0000_0100;

/// An empty message frame that another frame of its message follows (RFC 23): flags with only the
/// MORE bit, then a one-byte length of zero.
const EMPTY_FRAME_WITH_MORE: [u8; 2] = [0b0000_0001, 0];

/// How long a scripted pusher waits after its connection is refused, while the node that runs the
/// ingestor has not bound its PULL socket yet.
const CONNECT_RETRY: Duration = Duration::from_millis(50);

/// How long a scripted pusher keeps trying to reach the ingest endpoint before the step fails.
const CONNECT_BOUND: Duration = Duration::from_secs(30);

/// How often a heartbeating scripted peer sends a PING command once its handshake is done, as a
/// libzmq peer does at every `ZMQ_HEARTBEAT_IVL`: often enough that several fall between two
/// records of a scenario.
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);

/// How long a step waits for a heartbeating scripted peer to send the heartbeats it names, far
/// longer than they take on an idle host.
const HEARTBEATS_BOUND: Duration = Duration::from_secs(30);

/// The flags bit of a frame whose length takes eight bytes rather than one (RFC 23).
const LONG_FRAME_FLAG: u8 = 0b0000_0010;

/// The flags bit of a command frame (RFC 23).
const COMMAND_FRAME_FLAG: u8 = 0b0000_0100;

/// A scripted peer listening on the scenario's ZeroMQ emission endpoint. It answers every
/// connection with its greeting and a hostile frame where its `READY` belongs, and counts the
/// connections the emitter closed.
pub(crate) struct ScriptedZeroMqListener {
    closed: nervix_primitives::sync::watch::Receiver<usize>,
    _accepting: AbortOnDropHandle<()>,
}

/// A PULL peer that holds a connection to the node's listening emission endpoint, connects again
/// whenever its socket loses its peer, and keeps the payloads it receives.
pub(crate) struct ZeroMqEmissionPuller {
    /// How many times the puller has connected.
    connected: nervix_primitives::sync::watch::Receiver<usize>,
    /// Every payload the puller has received, in order.
    received: nervix_primitives::sync::watch::Receiver<Vec<String>>,
    _pulling: AbortOnDropHandle<()>,
}

/// A PULL peer, scripted over TCP, that sends a PING command with its handshake and then at every
/// [`HEARTBEAT_INTERVAL`], as a libzmq peer with `ZMQ_HEARTBEAT_IVL` set does, and keeps the
/// payloads the node sends it. Listening on the emission endpoint, it serves each connection the
/// emitter makes in turn.
pub(crate) struct HeartbeatingZeroMqPuller {
    /// How many connections the peer has completed its handshake on.
    connected: watch::Receiver<usize>,
    /// How many connections the node closed.
    closed: watch::Receiver<usize>,
    /// How many PING commands the peer has sent, over all its connections.
    heartbeats: watch::Receiver<usize>,
    /// Every payload the peer received, in order.
    received: watch::Receiver<Vec<String>>,
    _serving: AbortOnDropHandle<()>,
}

/// What a heartbeating scripted peer reports to the steps that watch it.
struct HeartbeatReports {
    connected: watch::Sender<usize>,
    closed: watch::Sender<usize>,
    heartbeats: watch::Sender<usize>,
    received: watch::Sender<Vec<String>>,
}

/// A raw connection to a node's listening ZeroMQ endpoint that never sends its greeting, as a port
/// scanner, a health check that only opens the port or a hung process holds one.
pub(crate) struct SilentZeroMqPeer {
    stream: TcpStream,
    /// An instant before the node accepted the connection, so the time since it is at least the
    /// time the node held the connection.
    connected: Instant,
    address: SocketAddr,
}

/// A frame the node sent a scripted peer.
struct NodeFrame {
    /// Whether the frame is a command rather than part of a message.
    command: bool,
    body: Vec<u8>,
}

/// The ZMTP 3.0 greeting of a peer that uses the NULL mechanism.
fn greeting() -> [u8; GREETING_BYTES] {
    let mut greeting = [0u8; GREETING_BYTES];
    greeting[0] = 0xff;
    greeting[9] = 0x7f;
    greeting[10] = 3;
    greeting[12..16].copy_from_slice(b"NULL");
    greeting
}

/// The `READY` command of a peer whose socket has type `socket_type`, such as `PUSH`.
fn ready(socket_type: &str) -> Vec<u8> {
    let mut body = vec![5];
    body.extend_from_slice(b"READY");
    body.push(11);
    body.extend_from_slice(b"Socket-Type");
    let length = u32::try_from(socket_type.len()).expect("a socket type is a short name");
    body.extend_from_slice(&length.to_be_bytes());
    body.extend_from_slice(socket_type.as_bytes());
    command(&body)
}

/// A short command frame whose whole body is `body`, whatever it says.
fn command(body: &[u8]) -> Vec<u8> {
    let length = u8::try_from(body.len()).expect("a scripted command is a short frame");
    let mut frame = vec![SHORT_COMMAND_FLAGS, length];
    frame.extend_from_slice(body);
    frame
}

/// The PING command of ZMTP 3.1 heartbeats (RFC 37) as libzmq sends it: the command's name and a
/// two-byte TTL, here zero, which asks the node for no deadline of its own.
fn ping() -> Vec<u8> {
    let mut body = vec![4];
    body.extend_from_slice(b"PING");
    body.extend_from_slice(&0u16.to_be_bytes());
    command(&body)
}

impl NodeFrame {
    /// Takes the first whole frame off `unread`, when `unread` holds one (RFC 23: the flags, then a
    /// length of one byte, or of eight where the flags say so, then the body).
    fn take(unread: &mut Vec<u8>) -> Option<Self> {
        let flags = *unread.first()?;
        let header = if flags & LONG_FRAME_FLAG == 0 { 2 } else { 9 };
        let length = match unread.get(1..header)? {
            [short] => usize::from(*short),
            long => {
                let long: [u8; 8] = long
                    .try_into()
                    .expect("the length of a long frame takes eight bytes");
                usize::try_from(u64::from_be_bytes(long))
                    .expect("a frame the node sends a scenario peer fits in memory")
            }
        };
        let end = header
            .checked_add(length)
            .expect("a frame the node sends a scenario peer fits in memory");
        let body = unread.get(header..end)?.to_vec();
        unread.drain(..end);
        Some(Self {
            command: flags & COMMAND_FRAME_FLAG != 0,
            body,
        })
    }
}

/// The header of a long frame that announces `announced` bytes and sends none of them, a command
/// frame where `command` says so (RFC 23: bit 1 says the length takes eight bytes, bit 2 marks a
/// command).
fn long_header(command: bool, announced: u64) -> Vec<u8> {
    let flags = if command { 0b0000_0110 } else { 0b0000_0010 };
    let mut header = vec![flags];
    header.extend_from_slice(&announced.to_be_bytes());
    header
}

fn announced_bytes(text: &str) -> u64 {
    text.parse()
        .unwrap_or_else(|error| panic!("'{text}' is not a number of bytes: {error}"))
}

/// Reads what the other side sends until it closes or resets the connection.
async fn read_until_closed(stream: &mut TcpStream) {
    let mut buffer = [0u8; 1024];
    loop {
        nervix_primitives::task::consume_budget().await;
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// Connects to an endpoint a node listens on, its ingest or its emission endpoint, waiting through
/// the refusals of a port the node has not bound yet.
async fn connect_to_node_endpoint(address: SocketAddr) -> TcpStream {
    let (stream, _attempted) = connect_to_node_endpoint_timed(address).await;
    stream
}

/// Connects as [`connect_to_node_endpoint`] does, and returns with the connection the instant its
/// successful attempt began, which is before the node accepted it.
async fn connect_to_node_endpoint_timed(address: SocketAddr) -> (TcpStream, Instant) {
    let deadline = Instant::now() + CONNECT_BOUND;
    loop {
        nervix_primitives::task::consume_budget().await;
        let attempted = Instant::now();
        match TcpStream::connect(address).await {
            Ok(stream) => return (stream, attempted),
            // The node has not bound its socket yet.
            Err(_) if Instant::now() < deadline => sleep(CONNECT_RETRY).await,
            Err(error) => {
                panic!("the node's endpoint {address} accepted no connection: {error}")
            }
        }
    }
}

/// The TCP address of the scenario's ZeroMQ `endpoint`, its ingest or its emission endpoint.
fn zeromq_endpoint(world: &ScenarioWorld, endpoint: &str) -> SocketAddr {
    match endpoint {
        "ingest" => zeromq_tcp_address(&world.zeromq_ingest_addr()),
        "emission" => zeromq_tcp_address(&world.zeromq_emit_addr),
        other => panic!("no ZeroMQ {other} endpoint; name the ingest or the emission endpoint"),
    }
}

/// Connects a scripted pusher to the node's ingest endpoint, which writes its greeting and `READY`
/// and then `after` in one go, and keeps it for the step that watches its connection.
async fn scripted_pusher_sends_after_its_handshake(world: &mut ScenarioWorld, after: &[u8]) {
    let address = zeromq_tcp_address(&world.zeromq_ingest_addr());
    let mut stream = connect_to_node_endpoint(address).await;
    let mut bytes = greeting().to_vec();
    bytes.extend(ready("PUSH"));
    bytes.extend_from_slice(after);
    stream
        .write_all(&bytes)
        .await
        .expect("the ingest endpoint takes a greeting, a READY and what follows them");
    world.scripted_zeromq_pusher = Some(stream);
}

#[when(
    expr = "a scripted ZeroMQ PUSH peer connects to the ingest endpoint and announces a message \
            of {word} bytes"
)]
async fn scripted_pusher_announces_a_message(world: &mut ScenarioWorld, announced: String) {
    let announced = announced_bytes(&announced);
    scripted_pusher_sends_after_its_handshake(world, &long_header(false, announced)).await;
}

#[when("a scripted ZeroMQ PUSH peer connects to the ingest endpoint and sends a second READY")]
async fn scripted_pusher_sends_a_second_ready(world: &mut ScenarioWorld) {
    scripted_pusher_sends_after_its_handshake(world, &ready("PUSH")).await;
}

#[when("a scripted ZeroMQ PUSH peer connects to the ingest endpoint and sends an empty command")]
async fn scripted_pusher_sends_an_empty_command(world: &mut ScenarioWorld) {
    scripted_pusher_sends_after_its_handshake(world, &command(&[])).await;
}

#[when(
    expr = "a scripted ZeroMQ PUSH peer connects to the ingest endpoint and sends {word} empty \
            frames in one write"
)]
async fn scripted_pusher_sends_empty_frames(world: &mut ScenarioWorld, count: String) {
    let count: usize = count
        .parse()
        .unwrap_or_else(|error| panic!("'{count}' is not a number of frames: {error}"));
    scripted_pusher_sends_after_its_handshake(world, &EMPTY_FRAME_WITH_MORE.repeat(count)).await;
}

#[then(expr = "the ingest endpoint closes the scripted ZeroMQ peer's connection within {string}")]
async fn ingest_endpoint_closes_the_scripted_pusher(world: &mut ScenarioWorld, bound: String) {
    let bound = parse_duration_text(&bound).expect("step duration must be a valid duration");
    let stream = world
        .scripted_zeromq_pusher
        .as_mut()
        .expect("a scripted ZeroMQ peer connected to the ingest endpoint");
    assert!(
        timeout(bound, read_until_closed(stream)).await.is_ok(),
        "the ingest endpoint kept the connection of a peer whose frames it refused for {bound:?}"
    );
    world.scripted_zeromq_pusher = None;
}

/// Answers one connection with a greeting and then `answer` where its `READY` belongs, then reads
/// it until the other side closes it.
async fn answer_the_handshake_with(mut stream: TcpStream, answer: &[u8]) {
    let mut bytes = greeting().to_vec();
    bytes.extend_from_slice(answer);
    if stream.write_all(&bytes).await.is_ok() {
        read_until_closed(&mut stream).await;
    }
}

#[given(
    expr = "a scripted ZeroMQ peer on the emission endpoint answers each connection with a READY \
            command announcing {word} bytes"
)]
async fn scripted_listener_announces_a_ready(world: &mut ScenarioWorld, announced: String) {
    let announced = announced_bytes(&announced);
    scripted_listener_on_the_emission_endpoint(world, long_header(true, announced)).await;
}

#[given(
    "a scripted ZeroMQ peer on the emission endpoint answers each connection with an empty command"
)]
async fn scripted_listener_answers_with_an_empty_command(world: &mut ScenarioWorld) {
    scripted_listener_on_the_emission_endpoint(world, command(&[])).await;
}

/// Listens on the scenario's emission endpoint, drawing a fresh port for it while its port is
/// taken.
async fn listen_on_the_emission_endpoint(world: &mut ScenarioWorld) -> TcpListener {
    let mut listener = None;
    for _ in 0..ZEROMQ_OBSERVER_BIND_ATTEMPTS {
        nervix_primitives::task::consume_budget().await;
        let address = zeromq_tcp_address(&world.zeromq_emit_addr);
        if let Ok(bound) = TcpListener::bind(address).await {
            listener = Some(bound);
            break;
        }
        world.zeromq_emit_addr = format!(
            "tcp://127.0.0.1:{}",
            draw_scenario_port(world, "replacement ZeroMQ emit")
        );
    }
    listener.unwrap_or_else(|| {
        panic!(
            "failed to listen on a generated ZeroMQ emission port after \
             {ZEROMQ_OBSERVER_BIND_ATTEMPTS} fresh port allocations"
        )
    })
}

/// Listens on the scenario's emission endpoint with a scripted peer that answers each connection
/// with its greeting and then `answer` where its `READY` belongs, and counts the connections the
/// emitter closed.
async fn scripted_listener_on_the_emission_endpoint(world: &mut ScenarioWorld, answer: Vec<u8>) {
    let listener = listen_on_the_emission_endpoint(world).await;
    let (closed_sender, closed) = nervix_primitives::sync::watch::channel(0usize);
    let accepting = nervix_primitives::task::spawn(async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            // The emitter dials one connection at a time, so each is answered to its end in turn.
            answer_the_handshake_with(stream, &answer).await;
            closed_sender.send_modify(|closed| {
                *closed = closed
                    .checked_add(1)
                    .expect("a scenario closes far fewer connections than usize::MAX");
            });
        }
    });
    world.scripted_zeromq_listener = Some(ScriptedZeroMqListener {
        closed,
        _accepting: AbortOnDropHandle::new(accepting),
    });
}

#[then(
    expr = "the emitter closes a connection the scripted ZeroMQ peer on the emission endpoint \
            answered within {string}"
)]
async fn emitter_closes_a_connection_the_scripted_listener_answered(
    world: &mut ScenarioWorld,
    bound: String,
) {
    let bound = parse_duration_text(&bound).expect("step duration must be a valid duration");
    let listener = world
        .scripted_zeromq_listener
        .as_mut()
        .expect("a scripted ZeroMQ peer listens on the emission endpoint");
    let closed = timeout(bound, listener.closed.wait_for(|closed| *closed > 0)).await;
    assert!(
        matches!(closed, Ok(Ok(_))),
        "the emitter kept every connection whose handshake it refused for {bound:?}"
    );
}

#[when("the scripted ZeroMQ peer on the emission endpoint stops listening")]
async fn scripted_listener_stops_listening(world: &mut ScenarioWorld) {
    let listener = world
        .scripted_zeromq_listener
        .take()
        .expect("a scripted ZeroMQ peer listens on the emission endpoint");
    drop(listener);
}

#[when(expr = "{int} ZeroMQ PUSH peer(s) connect(s) to the ingest endpoint")]
async fn push_peers_connect_to_the_ingest_endpoint(world: &mut ScenarioWorld, count: usize) {
    let address = world.zeromq_ingest_addr();
    for _ in 0..count {
        nervix_primitives::task::consume_budget().await;
        let pusher = connected_pusher(&address).await;
        world.zeromq_pushers.push(pusher);
    }
}

/// A PUSH peer connected to the node's listening socket at `address`. The driver connects again by
/// itself while the node has not bound its socket yet, and the peer connects again, as a ZeroMQ
/// peer does by itself, while the node closes its connection at once because the socket holds its
/// `max_connections`.
async fn connected_pusher(address: &str) -> PushSocket {
    let deadline = Instant::now() + CONNECT_BOUND;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut pusher = PushSocket::new();
        let remaining = deadline.saturating_duration_since(Instant::now());
        let Ok(connected) = timeout(remaining, pusher.connect(address)).await else {
            panic!("no ZeroMQ PUSH peer connected to {address} within {CONNECT_BOUND:?}");
        };
        match connected {
            Ok(()) => return pusher,
            Err(_) if Instant::now() < deadline => sleep(CONNECT_RETRY).await,
            Err(error) => panic!("a ZeroMQ PUSH peer failed to connect to {address}: {error}"),
        }
    }
}

#[when(expr = "ZeroMQ PUSH peer {int} publishes")]
async fn push_peer_publishes(world: &mut ScenarioWorld, peer: usize, #[step] step: &Step) {
    let payload = expand_placeholders(world, docstring(step));
    let pusher = peer
        .checked_sub(1)
        .and_then(|index| world.zeromq_pushers.get_mut(index))
        .unwrap_or_else(|| panic!("no ZeroMQ PUSH peer {peer} connected to the ingest endpoint"));
    pusher
        .send(payload.as_bytes().to_vec().into())
        .await
        .unwrap_or_else(|error| panic!("ZeroMQ PUSH peer {peer} failed to publish: {error}"));
}

/// Connects a raw TCP peer to `address` and reads until the node closes the connection, which it
/// must do within `bound` and before it sends a byte: a listening socket that holds its
/// `max_connections` closes one more connection at once, before its greeting.
async fn closed_before_the_node_sends_anything(address: SocketAddr, bound: Duration) {
    let mut stream = connect_to_node_endpoint(address).await;
    let mut buffer = [0u8; 1024];
    let mut received = 0usize;
    let closed = timeout(bound, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            match stream.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(read) => {
                    received = received
                        .checked_add(read)
                        .expect("a scenario peer reads far fewer bytes than usize::MAX");
                }
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "the node kept a connection to {address} beyond its max_connections open for {bound:?}"
    );
    assert_eq!(
        received, 0,
        "the node sent {received} bytes to a connection to {address} beyond its max_connections"
    );
}

#[then(
    expr = "a ZeroMQ peer connecting to the {word} endpoint is closed before the node sends \
            anything within {string}"
)]
async fn extra_peer_is_closed_before_the_node_sends_anything(
    world: &mut ScenarioWorld,
    endpoint: String,
    bound: String,
) {
    let bound = parse_duration_text(&bound).expect("step duration must be a valid duration");
    let address = zeromq_endpoint(world, &endpoint);
    closed_before_the_node_sends_anything(address, bound).await;
}

#[when(expr = "a silent ZeroMQ peer connects to the {word} endpoint")]
async fn silent_peer_connects(world: &mut ScenarioWorld, endpoint: String) {
    let address = zeromq_endpoint(world, &endpoint);
    let (stream, connected) = connect_to_node_endpoint_timed(address).await;
    world.silent_zeromq_peers.push(SilentZeroMqPeer {
        stream,
        connected,
        address,
    });
}

#[then(
    expr = "the silent ZeroMQ peer's connection ends after the node's greeting, no sooner than \
            {string} after it connected, within {string}"
)]
async fn silent_peer_is_closed_at_its_handshake_timeout(
    world: &mut ScenarioWorld,
    at_least: String,
    bound: String,
) {
    let at_least = parse_duration_text(&at_least).expect("step duration must be a valid duration");
    let bound = parse_duration_text(&bound).expect("step duration must be a valid duration");
    let peer = world
        .silent_zeromq_peers
        .last_mut()
        .expect("a silent ZeroMQ peer connected to a node's endpoint");
    let address = peer.address;
    let mut buffer = [0u8; 1024];
    let mut received = 0usize;
    let closed = timeout(bound, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            match peer.stream.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(read) => {
                    received = received
                        .checked_add(read)
                        .expect("a scenario peer reads far fewer bytes than usize::MAX");
                }
            }
        }
    })
    .await;
    let held = peer.connected.elapsed();
    assert!(
        closed.is_ok(),
        "the node kept the connection of a peer that never greeted {address} open for {bound:?}"
    );
    assert_eq!(
        received, GREETING_BYTES,
        "the node sent {received} bytes to a peer at {address} that never greeted it, rather than \
         its greeting alone"
    );
    assert!(
        held >= at_least,
        "the node closed the connection of a silent peer at {address} after {held:?}, sooner than \
         {at_least:?}"
    );
}

#[then(
    expr = "a ZeroMQ peer connecting to the {word} endpoint receives the node's greeting within \
            {string}"
)]
async fn new_peer_receives_the_greeting(
    world: &mut ScenarioWorld,
    endpoint: String,
    bound: String,
) {
    let bound = parse_duration_text(&bound).expect("step duration must be a valid duration");
    let address = zeromq_endpoint(world, &endpoint);
    let deadline = Instant::now() + bound;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut stream = connect_to_node_endpoint(address).await;
        let mut greeting = [0u8; GREETING_BYTES];
        let remaining = deadline.saturating_duration_since(Instant::now());
        let Ok(read) = timeout(remaining, stream.read_exact(&mut greeting)).await else {
            panic!("no ZeroMQ greeting from {address} within {bound:?}");
        };
        match read {
            Ok(_) => {
                assert_eq!(
                    (greeting[0], greeting[9]),
                    (0xff, 0x7f),
                    "the node at {address} sent something other than a ZMTP greeting"
                );
                return;
            }
            // The socket still holds its max_connections and closed the connection at once: a
            // ZeroMQ peer connects again by itself.
            Err(_) if Instant::now() < deadline => sleep(CONNECT_RETRY).await,
            Err(error) => {
                panic!("the node at {address} kept closing new connections for {bound:?}: {error}")
            }
        }
    }
}

#[when("a ZeroMQ PULL peer connects to the emission endpoint")]
async fn pull_peer_connects_to_the_emission_endpoint(world: &mut ScenarioWorld) {
    let address = world.zeromq_emit_addr.clone();
    let (connected_sender, mut connected) = nervix_primitives::sync::watch::channel(0usize);
    let (received_sender, received) = nervix_primitives::sync::watch::channel(Vec::new());
    let pulling = nervix_primitives::task::spawn(async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut puller = PullSocket::new();
            let mut events = puller.monitor();
            // The node's emitter binds the endpoint only once it starts, and a listening socket
            // that holds its max_connections closes a connection at once.
            if puller.connect(&address).await.is_err() {
                sleep(CONNECT_RETRY).await;
                continue;
            }
            connected_sender.send_modify(|connections| {
                *connections = connections
                    .checked_add(1)
                    .expect("a scenario connects far fewer times than usize::MAX");
            });
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    message = puller.recv() => {
                        let Ok(message) = message else {
                            break;
                        };
                        let Some(payload) = message.get(0) else {
                            continue;
                        };
                        let payload = String::from_utf8_lossy(payload).into_owned();
                        received_sender.send_modify(|received| received.push(payload));
                    }
                    event = events.next() => {
                        // The emitter's socket closed the connection, for example as it opened its
                        // socket again: connect again.
                        if matches!(event, Some(SocketEvent::Disconnected(_)) | None) {
                            break;
                        }
                    }
                }
            }
        }
    });
    let first_connected = matches!(
        timeout(
            CONNECT_BOUND,
            connected.wait_for(|connections| *connections > 0),
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        first_connected,
        "no ZeroMQ PULL peer connected to the emission endpoint within {CONNECT_BOUND:?}"
    );
    world.zeromq_emission_puller = Some(ZeroMqEmissionPuller {
        connected,
        received,
        _pulling: AbortOnDropHandle::new(pulling),
    });
}

#[then(
    expr = "the ZeroMQ PULL peer on the emission endpoint receives a payload containing {string} \
            within {string}"
)]
async fn pull_peer_receives_a_payload(world: &mut ScenarioWorld, fragment: String, bound: String) {
    let fragment = expand_placeholders(world, &fragment);
    let bound = parse_duration_text(&bound).expect("step duration must be a valid duration");
    let puller = world
        .zeromq_emission_puller
        .as_mut()
        .expect("a ZeroMQ PULL peer connected to the emission endpoint");
    let arrived = matches!(
        timeout(
            bound,
            puller
                .received
                .wait_for(|received| received.iter().any(|payload| payload.contains(&fragment))),
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        arrived,
        "the ZeroMQ PULL peer on the emission endpoint received no payload containing {fragment} \
         within {bound:?}; it received {:?} over {} connections",
        *puller.received.borrow(),
        *puller.connected.borrow()
    );
}

impl HeartbeatReports {
    /// Adds one to a count the steps watch.
    fn count_one(count: &watch::Sender<usize>) {
        count.send_modify(|count| {
            *count = count
                .checked_add(1)
                .expect("a scenario counts far fewer than usize::MAX");
        });
    }

    /// Completes the handshake of a PULL peer on `stream`, sending its first PING with it, then
    /// sends a PING at every [`HEARTBEAT_INTERVAL`] and keeps every payload the node sends until
    /// the node closes the connection.
    async fn serve(&self, stream: TcpStream) {
        let (mut reader, mut writer) = stream.into_split();
        let mut handshake = greeting().to_vec();
        handshake.extend(ready("PULL"));
        handshake.extend(ping());
        let mut node_greeting = [0u8; GREETING_BYTES];
        let opened = writer.write_all(&handshake).await.is_ok()
            && reader.read_exact(&mut node_greeting).await.is_ok();
        if opened {
            Self::count_one(&self.connected);
            Self::count_one(&self.heartbeats);
            self.exchange(&mut reader, &mut writer).await;
        }
        Self::count_one(&self.closed);
    }

    /// Sends a PING at every [`HEARTBEAT_INTERVAL`] and keeps the payload of every message the
    /// node sends, skipping its commands, until the node closes the connection.
    async fn exchange(&self, reader: &mut OwnedReadHalf, writer: &mut OwnedWriteHalf) {
        let mut pings = interval_at(Instant::now() + HEARTBEAT_INTERVAL, HEARTBEAT_INTERVAL);
        let mut unread = Vec::new();
        let mut buffer = [0u8; 4096];
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                _ = pings.tick() => {
                    if writer.write_all(&ping()).await.is_err() {
                        return;
                    }
                    Self::count_one(&self.heartbeats);
                }
                read = reader.read(&mut buffer) => {
                    let Ok(read @ 1..) = read else {
                        return;
                    };
                    unread.extend_from_slice(&buffer[..read]);
                    while let Some(frame) = NodeFrame::take(&mut unread) {
                        if !frame.command {
                            let payload = String::from_utf8_lossy(&frame.body).into_owned();
                            self.received.send_modify(|received| received.push(payload));
                        }
                    }
                }
            }
        }
    }
}

impl HeartbeatingZeroMqPuller {
    /// Starts `serve` with the reports of a new peer, and keeps what it reports for the steps.
    fn start<Serve, Serving>(serve: Serve) -> Self
    where
        Serve: FnOnce(HeartbeatReports) -> Serving,
        Serving: Future<Output = ()> + Send + 'static,
    {
        let (connected_sender, connected) = watch::channel(0usize);
        let (closed_sender, closed) = watch::channel(0usize);
        let (heartbeats_sender, heartbeats) = watch::channel(0usize);
        let (received_sender, received) = watch::channel(Vec::new());
        let reports = HeartbeatReports {
            connected: connected_sender,
            closed: closed_sender,
            heartbeats: heartbeats_sender,
            received: received_sender,
        };
        let serving = nervix_primitives::task::spawn(serve(reports));
        Self {
            connected,
            closed,
            heartbeats,
            received,
            _serving: AbortOnDropHandle::new(serving),
        }
    }

    /// What the peer has seen so far, for a failing step's message.
    fn seen(&self) -> String {
        format!(
            "it received {:?} over {} connections, {} of which the node closed, and sent {} PING \
             commands",
            *self.received.borrow(),
            *self.connected.borrow(),
            *self.closed.borrow(),
            *self.heartbeats.borrow()
        )
    }
}

#[when("a scripted ZeroMQ PULL peer that sends heartbeats connects to the emission endpoint")]
async fn heartbeating_puller_connects(world: &mut ScenarioWorld) {
    let address = zeromq_tcp_address(&world.zeromq_emit_addr);
    // The node's emitter binds the endpoint only once it starts.
    let stream = connect_to_node_endpoint(address).await;
    let mut puller = HeartbeatingZeroMqPuller::start(|reports| async move {
        reports.serve(stream).await;
    });
    let handshaken = matches!(
        timeout(
            CONNECT_BOUND,
            puller.connected.wait_for(|connected| *connected > 0)
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        handshaken,
        "the heartbeating ZeroMQ PULL peer finished no handshake with the emission endpoint \
         within {CONNECT_BOUND:?}; {}",
        puller.seen()
    );
    world.heartbeating_zeromq_puller = Some(puller);
}

#[given("a scripted ZeroMQ PULL peer that sends heartbeats listens on the emission endpoint")]
async fn heartbeating_puller_listens(world: &mut ScenarioWorld) {
    let listener = listen_on_the_emission_endpoint(world).await;
    let puller = HeartbeatingZeroMqPuller::start(|reports| async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            // The emitter dials one connection at a time, so each is served to its end in turn.
            reports.serve(stream).await;
        }
    });
    world.heartbeating_zeromq_puller = Some(puller);
}

#[then(
    expr = "the scripted ZeroMQ PULL peer receives a payload containing {string} within {string}"
)]
async fn heartbeating_puller_receives_a_payload(
    world: &mut ScenarioWorld,
    fragment: String,
    bound: String,
) {
    let fragment = expand_placeholders(world, &fragment);
    let bound = parse_duration_text(&bound).expect("step duration must be a valid duration");
    let puller = world
        .heartbeating_zeromq_puller
        .as_mut()
        .expect("a scripted ZeroMQ PULL peer that sends heartbeats is on the emission endpoint");
    let arrived = matches!(
        timeout(
            bound,
            puller
                .received
                .wait_for(|received| received.iter().any(|payload| payload.contains(&fragment))),
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        arrived,
        "the scripted ZeroMQ PULL peer received no payload containing {fragment} within \
         {bound:?}; {}",
        puller.seen()
    );
}

#[when(expr = "the scripted ZeroMQ PULL peer has sent {int} more heartbeats")]
async fn heartbeating_puller_sends_more_heartbeats(world: &mut ScenarioWorld, more: usize) {
    let puller = world
        .heartbeating_zeromq_puller
        .as_mut()
        .expect("a scripted ZeroMQ PULL peer that sends heartbeats is on the emission endpoint");
    let target = puller
        .heartbeats
        .borrow()
        .checked_add(more)
        .expect("a scenario counts far fewer heartbeats than usize::MAX");
    let sent = matches!(
        timeout(
            HEARTBEATS_BOUND,
            puller
                .heartbeats
                .wait_for(|heartbeats| *heartbeats >= target)
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        sent,
        "the scripted ZeroMQ PULL peer sent fewer than {target} PING commands within \
         {HEARTBEATS_BOUND:?}; {}",
        puller.seen()
    );
}

#[then("the node still holds the scripted ZeroMQ PULL peer's first connection")]
async fn node_holds_the_heartbeating_pullers_first_connection(world: &mut ScenarioWorld) {
    let puller = world
        .heartbeating_zeromq_puller
        .as_ref()
        .expect("a scripted ZeroMQ PULL peer that sends heartbeats is on the emission endpoint");
    let connected = *puller.connected.borrow();
    let closed = *puller.closed.borrow();
    assert!(
        connected == 1 && closed == 0,
        "the node did not keep the scripted ZeroMQ PULL peer's first connection; {}",
        puller.seen()
    );
}
