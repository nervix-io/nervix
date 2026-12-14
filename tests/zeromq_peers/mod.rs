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
//!   listening socket's `max_connections`, which the node closes before it sends anything.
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
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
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
    let deadline = Instant::now() + CONNECT_BOUND;
    loop {
        nervix_primitives::task::consume_budget().await;
        match TcpStream::connect(address).await {
            Ok(stream) => return stream,
            // The node has not bound its socket yet.
            Err(_) if Instant::now() < deadline => sleep(CONNECT_RETRY).await,
            Err(error) => {
                panic!("the node's endpoint {address} accepted no connection: {error}")
            }
        }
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

#[when(expr = "{int} ZeroMQ PUSH peers connect to the ingest endpoint")]
async fn push_peers_connect_to_the_ingest_endpoint(world: &mut ScenarioWorld, count: usize) {
    let address = world.zeromq_ingest_addr();
    for _ in 0..count {
        nervix_primitives::task::consume_budget().await;
        let mut pusher = PushSocket::new();
        // The driver connects again by itself while the node has not bound its socket yet.
        timeout(CONNECT_BOUND, pusher.connect(&address))
            .await
            .unwrap_or_else(|_| {
                panic!("no ZeroMQ PUSH peer connected to {address} within {CONNECT_BOUND:?}")
            })
            .unwrap_or_else(|error| {
                panic!("a ZeroMQ PUSH peer failed to connect to {address}: {error}")
            });
        world.zeromq_pushers.push(pusher);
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
    let address = match endpoint.as_str() {
        "ingest" => zeromq_tcp_address(&world.zeromq_ingest_addr()),
        "emission" => zeromq_tcp_address(&world.zeromq_emit_addr),
        other => panic!("no ZeroMQ {other} endpoint; name the ingest or the emission endpoint"),
    };
    closed_before_the_node_sends_anything(address, bound).await;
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
