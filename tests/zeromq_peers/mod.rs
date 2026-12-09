//! Outside the layer order: the steps that drive a node's ZeroMQ sockets with a scripted peer.
//!
//! - **Owns.** Raw TCP peers that write the exact ZMTP bytes a hostile peer sends: a pusher that
//!   announces a message larger than the ingestor's client admits, and a listener on the emission
//!   endpoint whose handshake announces a `READY` larger than the emitter's client admits. Watching
//!   whether the node closes those connections.
//! - **Depends on.** The scenario's ZeroMQ ingest and emission addresses, loopback TCP and Tokio's
//!   I/O traits.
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

use super::*;

/// The bytes of a ZMTP 3.0 greeting, which RFC 23 fixes.
const GREETING_BYTES: usize = 64;

/// How long a scripted pusher waits after its connection is refused, while the node that runs the
/// ingestor has not bound its PULL socket yet.
const CONNECT_RETRY: Duration = Duration::from_millis(50);

/// How long a scripted pusher keeps trying to reach the ingest endpoint before the step fails.
const CONNECT_BOUND: Duration = Duration::from_secs(30);

/// A scripted peer listening on the scenario's ZeroMQ emission endpoint. It answers every
/// connection with its greeting and a `READY` that announces more than the emitter admits, and
/// counts the connections the emitter closed.
pub(crate) struct ScriptedZeroMqListener {
    closed: nervix_primitives::sync::watch::Receiver<usize>,
    _accepting: AbortOnDropHandle<()>,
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
    let mut frame = vec![0b0000_0100];
    frame.push(u8::try_from(body.len()).expect("a READY with one short property is short"));
    frame.extend_from_slice(&body);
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

/// Connects to the node's ingest endpoint, waiting through the refusals of a port the node has
/// not bound yet.
async fn connect_to_ingest_endpoint(address: SocketAddr) -> TcpStream {
    let deadline = Instant::now() + CONNECT_BOUND;
    loop {
        nervix_primitives::task::consume_budget().await;
        match TcpStream::connect(address).await {
            Ok(stream) => return stream,
            // The node has not bound its PULL socket yet.
            Err(_) if Instant::now() < deadline => sleep(CONNECT_RETRY).await,
            Err(error) => {
                panic!("the ingest endpoint {address} accepted no connection: {error}")
            }
        }
    }
}

#[when(
    expr = "a scripted ZeroMQ PUSH peer connects to the ingest endpoint and announces a message \
            of {word} bytes"
)]
async fn scripted_pusher_announces_a_message(world: &mut ScenarioWorld, announced: String) {
    let announced = announced_bytes(&announced);
    let address = zeromq_tcp_address(&world.zeromq_ingest_addr());
    let mut stream = connect_to_ingest_endpoint(address).await;
    let mut bytes = greeting().to_vec();
    bytes.extend(ready("PUSH"));
    bytes.extend(long_header(false, announced));
    stream
        .write_all(&bytes)
        .await
        .expect("the ingest endpoint takes a greeting, a READY and a frame header");
    world.scripted_zeromq_pusher = Some(stream);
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
        "the ingest endpoint kept the connection of a peer that announced more than its client \
         admits for {bound:?}"
    );
    world.scripted_zeromq_pusher = None;
}

/// Answers one connection with a greeting and a `READY` announcing `announced` bytes, then reads
/// it until the other side closes it.
async fn answer_with_an_announced_ready(mut stream: TcpStream, announced: u64) {
    let mut bytes = greeting().to_vec();
    bytes.extend(long_header(true, announced));
    if stream.write_all(&bytes).await.is_ok() {
        read_until_closed(&mut stream).await;
    }
}

#[given(
    expr = "a scripted ZeroMQ peer on the emission endpoint answers each connection with a READY \
            command announcing {word} bytes"
)]
async fn scripted_listener_on_the_emission_endpoint(world: &mut ScenarioWorld, announced: String) {
    let announced = announced_bytes(&announced);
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
    let listener = listener.unwrap_or_else(|| {
        panic!(
            "failed to listen on a generated ZeroMQ emission port after \
             {ZEROMQ_OBSERVER_BIND_ATTEMPTS} fresh port allocations"
        )
    });
    let (closed_sender, closed) = nervix_primitives::sync::watch::channel(0usize);
    let accepting = nervix_primitives::task::spawn(async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            // The emitter dials one connection at a time, so each is answered to its end in turn.
            answer_with_an_announced_ready(stream, announced).await;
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
        "the emitter kept every connection whose READY announced more than its client admits for \
         {bound:?}"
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
