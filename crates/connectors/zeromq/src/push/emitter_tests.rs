//! The bounds a ZeroMQ client's keys set on its PUSH emitter: connecting to the peer within
//! `connect_timeout_ms`, each send within `timeout_ms`, and each peer's handshake within
//! `max_message_size`.
//!
//! Each test drives the production emitter against a loopback peer: a port that refuses every
//! connection, a listener that takes a connection and never greets it, a scripted peer whose
//! handshake announces more than the client admits, or a PULL socket that completes the ZMTP
//! handshake and then reads a connection only while something receives from it.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    ClientConfigKey, DeadlineElapsed, EmitterConnector as _, EmitterLifecycle as _,
    EmitterLifecycleError, EmitterOpenError, EmitterRecord, EmitterRecordId, EmitterStartResult,
    EmitterWriteError, PerRecordOutcomeParts, RecordEmitter,
};
use nervix_models::{ClientConfigEntry, DEFAULT_CONNECT_TIMEOUT, Timestamp};
use nervix_primitives::{
    net::{TcpListener, TcpSocket},
    stream::{Stream, StreamExt as _},
    task::spawn,
    time::{Instant, pause, resume, sleep, timeout},
};
use zeromq::{PullSocket, Socket as _, SocketEvent, SocketRecv as _, ZmqError};

use super::{ZEROMQ, ZeroMqPushEmitter, ZeroMqPushEmitterError};
use crate::scripted_peer::{AnnouncedFrame, ScriptedPeer, TERABYTE};

/// How long a test waits for an open or a publish before it reports that nothing bounded the
/// wait. On a paused clock it passes as soon as nothing else is pending.
const UNBOUNDED_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// One message larger than every buffer between the emitter and a peer that reads nothing: the
/// emitter's socket send buffer, which Linux grows to at most 4 MiB unless `net.ipv4.tcp_wmem` says
/// otherwise, and the receive buffer of a peer that never reads, which keeps its initial size.
const LARGER_THAN_THE_CONNECTION: usize = 16 * 1024 * 1024;

/// How long a peer may take to read one message once it starts reading. Generous, because the
/// read ends as soon as the message arrives.
const READ_BOUND: Duration = Duration::from_secs(60);

/// The client's `max_message_size`: a PUSH socket reads only its peers' handshake, which is far
/// smaller.
const MESSAGE_SIZE: &str = "1048576";

/// How long a listening socket of these tests waits after an accept fails for a reason of its
/// own, the node's default. No accept of theirs fails that way.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// A `handshake_timeout_ms` no peer of these tests reaches unless it means to.
const PEERS_GREET_WITHIN: &str = "60000";

fn entries(pairs: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
    pairs
        .iter()
        .map(|(key, value)| ClientConfigEntry {
            key: (*key).to_string(),
            value: (*value).to_string(),
        })
        .collect()
}

/// A loopback address whose port the returned socket holds without listening, so every
/// connection to it is refused for as long as the socket lives.
fn refusing_address() -> (TcpSocket, String) {
    let socket = TcpSocket::new_v4().assured("an IPv4 TCP socket can be created");
    socket
        .bind("127.0.0.1:0".parse().assured("a literal socket address"))
        .assured("a loopback TCP port is available");
    let address = socket.local_addr().assured("the socket is bound");
    (socket, format!("tcp://{address}"))
}

/// A PULL peer bound to a loopback port. It completes the ZMTP handshake of every connection,
/// and reads nothing more from a connection unless something receives from it.
async fn pull_peer() -> (PullSocket, String) {
    let mut peer = PullSocket::new();
    let endpoint = peer
        .bind("tcp://127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    (peer, endpoint.to_string())
}

/// Constructs the network-free owner from the test's client entries.
async fn prepared(config: &[(&str, &str)]) -> EmitterStartResult<ZeroMqPushEmitter> {
    ZeroMqPushEmitter::open(
        super::ZeroMqPushEmitterConfig {
            config: entries(config),
            accept_retry_delay: ACCEPT_RETRY_DELAY,
        },
        nervix_connector_fake::FakeEmitterHost::default().host(),
    )
    .await
}

/// Acquires the transport and fails if the configured connect deadline does not bound it.
async fn connected(
    config: &[(&str, &str)],
) -> nervix_connector::EmitterLifecycleResult<ZeroMqPushEmitter> {
    let mut emitter = prepared(config)
        .await
        .assured("the connection fixture has valid configuration");
    let resumed = timeout(UNBOUNDED_WAIT, emitter.resume()).await;
    let Ok(resumed) = resumed else {
        panic!("nothing bounded resume after {UNBOUNDED_WAIT:?}");
    };
    resumed?;
    Ok(emitter)
}

/// The description the emitter host shows for `failure`: its first printable attachment.
fn description<C>(failure: &Report<C>) -> &String {
    failure
        .frames()
        .find_map(|frame| frame.downcast_ref::<String>())
        .assured("the failure carries a message")
}

/// Asserts that the driver's failure is the typed frame beneath `step`, and that the description
/// the emitter shows names the step and then that failure, which it returns as text.
fn assert_driver_cause_beneath<C>(failure: &Report<C>, step: &ZeroMqPushEmitterError) -> String {
    assert_eq!(
        failure.downcast_ref::<ZeroMqPushEmitterError>(),
        Some(step),
        "{failure:?}"
    );
    let cause = failure
        .downcast_ref::<ZmqError>()
        .assured("the driver's failure stays the typed frame beneath the step")
        .to_string();
    let shown = description(failure);
    assert!(
        shown.starts_with(&format!("{step}: {cause}")),
        "the emitter shows the step and then the driver's cause '{cause}': {shown}"
    );
    cause
}

#[nervix_primitives::test]
async fn a_failed_bind_keeps_its_typed_cause_and_the_same_owner_can_resume() {
    let occupied = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    let address = occupied.local_addr().assured("the listener is bound");
    let address = format!("tcp://{address}");
    let mut emitter = prepared(&[
        ("addr", &address),
        ("max_message_size", MESSAGE_SIZE),
        ("bind", "true"),
        ("handshake_timeout_ms", PEERS_GREET_WITHIN),
        ("max_connections", "16"),
    ])
    .await
    .assured("opening prepares the occupied address without binding it");
    let resumed = timeout(READ_BOUND, emitter.resume())
        .await
        .assured("the occupied bind returns");
    let Err(refused) = resumed else {
        panic!("another listener owns the configured address");
    };
    assert_eq!(
        refused.current_context(),
        &EmitterLifecycleError::Resume {
            connector: ZEROMQ.keyword()
        }
    );
    assert_eq!(
        refused.downcast_ref::<EmitterOpenError>(),
        Some(&EmitterOpenError::Initialize {
            connector: ZEROMQ.keyword()
        })
    );
    let cause = assert_driver_cause_beneath(
        &refused,
        &ZeroMqPushEmitterError::Bind {
            addr: address.clone(),
        },
    );
    let rendered = format!("{refused:#}");
    assert!(
        rendered.contains(&address) && rendered.contains(&cause),
        "the rendered chain names the address and the driver's cause: {rendered}"
    );
    assert!(emitter.needs_resume());
    drop(occupied);
    timeout(READ_BOUND, emitter.resume())
        .await
        .assured("the released address can be bound")
        .assured("the retained owner resumes without opening again");
    assert!(!emitter.needs_resume());
    assert_eq!(
        emitter
            .finish(Instant::now())
            .await
            .assured("nothing was published"),
        nervix_connector::EmitterFinish::NothingHeld
    );
    emitter.close().await.assured("the bound socket closes");
}

#[nervix_primitives::test(start_paused = true)]
async fn opening_prepares_configuration_without_dialling_or_binding() {
    let (_occupied, address) = refusing_address();
    let started = Instant::now();
    for config in [
        vec![
            ("addr", address.as_str()),
            ("max_message_size", MESSAGE_SIZE),
            ("bind", "false"),
        ],
        vec![
            ("addr", address.as_str()),
            ("max_message_size", MESSAGE_SIZE),
            ("bind", "true"),
            ("handshake_timeout_ms", PEERS_GREET_WITHIN),
            ("max_connections", "16"),
        ],
    ] {
        let mut emitter = prepared(&config)
            .await
            .assured("opening uses no socket even when the port is occupied");
        assert!(emitter.needs_resume());
        assert_eq!(started.elapsed(), Duration::ZERO);
    }
}

#[nervix_primitives::test]
async fn invalid_bind_is_a_configuration_refusal_before_the_socket_opens() {
    let error = match prepared(&[
        ("addr", "tcp://127.0.0.1:not-a-port"),
        ("max_message_size", MESSAGE_SIZE),
        ("bind", "yes"),
    ])
    .await
    {
        Ok(_) => panic!("an invalid bind value cannot open a socket"),
        Err(error) => error,
    };
    assert_eq!(
        error.current_context(),
        &EmitterOpenError::InvalidConfiguration {
            connector: ZEROMQ.keyword()
        }
    );
    assert!(error.contains::<nervix_connector::ClientConfigError>());
}

#[nervix_primitives::test]
async fn a_connect_the_driver_refuses_names_the_address_and_keeps_the_cause() {
    // The driver refuses an endpoint whose port it cannot read before it dials anything, so no
    // deadline is involved.
    let address = "tcp://127.0.0.1:not-a-port";

    let failure = connected(&[("addr", address), ("max_message_size", MESSAGE_SIZE)])
        .await
        .err()
        .assured("the driver cannot connect to an endpoint without a port");

    assert_eq!(
        failure.current_context(),
        &EmitterLifecycleError::Resume {
            connector: ZEROMQ.keyword()
        }
    );
    assert_eq!(
        failure.downcast_ref::<EmitterOpenError>(),
        Some(&EmitterOpenError::Initialize {
            connector: ZEROMQ.keyword()
        })
    );
    assert_driver_cause_beneath(
        &failure,
        &ZeroMqPushEmitterError::Connect {
            addr: address.to_string(),
        },
    );
    assert!(!failure.contains::<DeadlineElapsed>(), "{failure:?}");
}

/// Publishes one record of `size` bytes, and fails the test if nothing bounds the publish.
async fn publish(
    connector: &mut ZeroMqPushEmitter,
    size: usize,
) -> PerRecordOutcomeParts<EmitterRecordId> {
    let record = EmitterRecord::new(
        EmitterRecordId::new(0),
        None,
        vec![b'x'; size],
        Vec::new(),
        Timestamp::from_unix_nanos(0),
    );
    let published = timeout(UNBOUNDED_WAIT, connector.publish(vec![record])).await;
    let Ok(outcome) = published else {
        panic!("nothing bounded the publish, which still waited after {UNBOUNDED_WAIT:?}");
    };
    outcome.into_parts()
}

/// Asserts that `failure` ran out of the deadline `key` set to `bound`, with the elapsed deadline
/// beneath it, and that its message leads the report, as the emitter shows it.
fn assert_elapsed<C>(failure: &Report<C>, key: ClientConfigKey, bound: Duration, message: &str) {
    let elapsed = failure
        .frames()
        .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
        .assured("the elapsed deadline stays beneath the failure");
    assert_eq!(elapsed.key, &key);
    assert_eq!(elapsed.bound, bound);
    assert_eq!(description(failure), message);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_resume_whose_peer_refuses_every_connection_fails_at_connect_timeout_ms() {
    let (_refusing, address) = refusing_address();
    let started = Instant::now();

    let failure = connected(&[
        ("addr", &address),
        ("max_message_size", MESSAGE_SIZE),
        ("connect_timeout_ms", "1000"),
    ])
    .await
    .err()
    .assured("a peer that refuses every connection never accepts the emitter");

    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert_eq!(
        failure.current_context(),
        &EmitterLifecycleError::Resume {
            connector: ZEROMQ.keyword()
        }
    );
    assert_elapsed(
        &failure,
        ClientConfigKey::CONNECT_TIMEOUT,
        Duration::from_secs(1),
        "connecting to the ZeroMQ peer did not finish within connect_timeout_ms 1s",
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_resume_whose_peer_never_answers_its_handshake_fails_at_connect_timeout_ms() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    let address = format!(
        "tcp://{}",
        listener.local_addr().assured("the listener is bound")
    );
    // The peer takes the emitter's connection and never sends its ZMTP greeting.
    let peer = spawn(async move {
        let (connection, _) = listener
            .accept()
            .await
            .assured("the emitter connects to the peer");
        connection
    });
    let started = Instant::now();

    let failure = connected(&[
        ("addr", &address),
        ("max_message_size", MESSAGE_SIZE),
        ("connect_timeout_ms", "1000"),
    ])
    .await
    .err()
    .assured("a peer that never greets the emitter never completes the handshake");

    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert_eq!(
        failure.current_context(),
        &EmitterLifecycleError::Resume {
            connector: ZEROMQ.keyword()
        }
    );
    assert_elapsed(
        &failure,
        ClientConfigKey::CONNECT_TIMEOUT,
        Duration::from_secs(1),
        "connecting to the ZeroMQ peer did not finish within connect_timeout_ms 1s",
    );
    let _held = peer
        .await
        .assured("the peer held the connection it accepted");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_resume_without_connect_timeout_ms_takes_the_default_deadline() {
    let (_refusing, address) = refusing_address();
    let started = Instant::now();

    let failure = connected(&[("addr", &address), ("max_message_size", MESSAGE_SIZE)])
        .await
        .err()
        .assured("a peer that refuses every connection never accepts the emitter");

    assert_eq!(started.elapsed(), DEFAULT_CONNECT_TIMEOUT);
    assert_elapsed(
        &failure,
        ClientConfigKey::CONNECT_TIMEOUT,
        DEFAULT_CONNECT_TIMEOUT,
        "connecting to the ZeroMQ peer did not finish within connect_timeout_ms 30s",
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_deadline_that_breaks_the_rule_fails_the_open_as_invalid_configuration() {
    let (_refusing, address) = refusing_address();
    for bind in ["false", "true"] {
        for key in ["connect_timeout_ms", "timeout_ms"] {
            for value in ["0", "1s", ""] {
                let failure = prepared(&[
                    ("addr", &address),
                    ("max_message_size", MESSAGE_SIZE),
                    ("bind", bind),
                    (key, value),
                ])
                .await
                .err()
                .assured("a deadline that breaks the rule never opens a socket");
                assert_eq!(
                    failure.current_context(),
                    &EmitterOpenError::InvalidConfiguration {
                        connector: ZEROMQ.keyword()
                    },
                    "bind {bind}, {key} {value:?}: {failure:?}"
                );
            }
        }
    }
}

#[nervix_primitives::test]
async fn a_send_to_a_peer_that_stops_reading_fails_at_timeout_ms() {
    let (_peer, address) = pull_peer().await;
    let mut connector = connected(&[
        ("addr", &address),
        ("max_message_size", MESSAGE_SIZE),
        ("timeout_ms", "2000"),
    ])
    .await
    .assured("the peer completes the handshake");
    // The send fills every buffer between the emitter and the peer and then waits for room, which
    // the peer never makes; the clock stops so the deadline is measured exactly.
    pause();
    let started = Instant::now();

    let outcome = publish(&mut connector, LARGER_THAN_THE_CONNECTION).await;

    // The clock paused between two of its millisecond ticks, and Tokio rounds a deadline up to
    // the next tick.
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_secs(2) && elapsed <= Duration::from_millis(2_001),
        "the send failed after {elapsed:?}"
    );
    assert!(outcome.delivered.is_empty());
    assert!(
        connector.needs_resume(),
        "a partial failed frame retires its socket"
    );
    let failure = outcome
        .infrastructure_error
        .assured("a send the peer never reads fails the publish");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ZEROMQ.keyword()
        }
    );
    assert_elapsed(
        &failure,
        ClientConfigKey::TIMEOUT,
        Duration::from_secs(2),
        "sending a message to the ZeroMQ peer did not finish within timeout_ms 2s",
    );
}

#[nervix_primitives::test]
async fn a_send_its_peer_reads_within_timeout_ms_delivers_the_message() {
    let (mut peer, address) = pull_peer().await;
    let mut connector = connected(&[
        ("addr", &address),
        ("max_message_size", MESSAGE_SIZE),
        ("timeout_ms", "2000"),
    ])
    .await
    .assured("the peer completes the handshake");
    let reader = spawn(async move {
        let received = timeout(READ_BOUND, peer.recv()).await;
        let Ok(received) = received else {
            panic!("the peer did not read the message within {READ_BOUND:?}");
        };
        let message = received.assured("the peer receives the message");
        let frames = message.into_vec();
        let payload = frames
            .first()
            .assured("a message carries its payload frame");
        payload.to_vec()
    });

    let outcome = publish(&mut connector, 1_024).await;

    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    assert!(outcome.infrastructure_error.is_none());
    let received = reader.await.assured("the peer read the message");
    assert_eq!(received, vec![b'x'; 1_024]);
}

#[nervix_primitives::test]
async fn a_send_without_timeout_ms_waits_for_its_peer_to_read() {
    let (mut peer, address) = pull_peer().await;
    let mut connector = connected(&[("addr", &address), ("max_message_size", MESSAGE_SIZE)])
        .await
        .assured("the peer completes the handshake");
    pause();
    let reader = spawn(async move {
        // The peer reads nothing for an hour. It then reads the whole message on the real clock,
        // because the kernel signals the room each read makes on timers of its own, which a paused
        // clock would skip past.
        sleep(Duration::from_secs(3_600)).await;
        resume();
        let received = timeout(READ_BOUND, peer.recv()).await;
        let Ok(received) = received else {
            panic!("the peer did not read the message within {READ_BOUND:?}");
        };
        let message = received.assured("the peer receives the message");
        let frames = message.into_vec();
        let payload = frames
            .first()
            .assured("a message carries its payload frame");
        payload.len()
    });
    let started = Instant::now();

    let outcome = publish(&mut connector, LARGER_THAN_THE_CONNECTION).await;

    assert!(started.elapsed() >= Duration::from_secs(3_600));
    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    assert!(outcome.infrastructure_error.is_none());
    let received = reader.await.assured("the peer read the whole message");
    assert_eq!(received, LARGER_THAN_THE_CONNECTION);
}

#[nervix_primitives::test]
async fn a_send_with_no_peer_connected_fails_without_holding_the_message() {
    // A bound PUSH socket that no peer has connected to. The driver hands every message back.
    let mut connector = connected(&[
        ("addr", "tcp://127.0.0.1:0"),
        ("max_message_size", MESSAGE_SIZE),
        ("bind", "true"),
        ("handshake_timeout_ms", PEERS_GREET_WITHIN),
        ("max_connections", "16"),
    ])
    .await
    .assured("a loopback TCP port is available");

    let outcome = publish(&mut connector, 1_024).await;

    assert!(outcome.delivered.is_empty());
    assert!(connector.needs_resume(), "a failed send retires its socket");
    let failure = outcome
        .infrastructure_error
        .assured("a send without a peer fails the publish");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ZEROMQ.keyword()
        }
    );
    assert_eq!(
        failure.downcast_ref::<ZeroMqPushEmitterError>(),
        Some(&ZeroMqPushEmitterError::NoPeer)
    );
    // The driver's failure carries the unsent message, which is the record's payload.
    assert!(
        !failure.contains::<ZmqError>(),
        "the report keeps none of the driver's returned message: {failure:?}"
    );
    assert_eq!(
        description(&failure),
        &ZeroMqPushEmitterError::NoPeer.to_string()
    );
}

#[test]
fn a_send_the_driver_refuses_keeps_its_typed_cause() {
    let refused = ZmqError::Network(io::Error::from(io::ErrorKind::BrokenPipe));

    let failure = ZeroMqPushEmitter::publish_error(refused);

    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ZEROMQ.keyword()
        }
    );
    assert_driver_cause_beneath(&failure, &ZeroMqPushEmitterError::Send);
    let Some(ZmqError::Network(cause)) = failure.downcast_ref::<ZmqError>() else {
        panic!("the driver's network failure stays beneath the send: {failure:?}");
    };
    assert_eq!(cause.kind(), io::ErrorKind::BrokenPipe);
}

/// The entity declares that its peer answers nothing, which the emitter keeps: a bind its address
/// refuses and a send its peer never takes are transient failures, and once its socket is ready the
/// host's verification hook has no entity to look up.
#[nervix_primitives::test]
async fn a_push_emitter_whose_peer_answers_nothing_fails_transiently_and_verifies_nothing() {
    assert_eq!(
        nervix_models::EmitterEntityCapabilities::external_answers_of(ZeroMqPushEmitter::KIND),
        nervix_models::ExternalAnswers::None
    );
    let occupied = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    let address = occupied.local_addr().assured("the listener is bound");
    let address = format!("tcp://{address}");
    let mut emitter = prepared(&[
        ("addr", &address),
        ("max_message_size", MESSAGE_SIZE),
        ("bind", "true"),
        ("handshake_timeout_ms", PEERS_GREET_WITHIN),
        ("max_connections", "16"),
    ])
    .await
    .assured("opening prepares the occupied address without binding it");
    let resumed = timeout(READ_BOUND, emitter.resume())
        .await
        .assured("the occupied bind returns");
    let Err(refused) = resumed else {
        panic!("another listener owns the configured address");
    };
    assert_eq!(
        refused.current_context().outcome(),
        nervix_models::ConnectorOutcome::Transient
    );

    drop(occupied);
    timeout(READ_BOUND, emitter.resume())
        .await
        .assured("the released address can be bound")
        .assured("the retained owner resumes without opening again");
    assert!(
        emitter.verify_entity().is_none(),
        "a socket address names no entity the emitter could look up"
    );
    // A bound socket with no connected peer cannot hand the frame to anyone, so the send fails.
    let outcome = publish(&mut emitter, 1).await;
    let failure = outcome
        .infrastructure_error
        .assured("a send with no connected peer fails the publish");
    assert!(outcome.rejected.is_empty(), "the peer rejects no record");
    assert_eq!(
        failure.current_context().outcome(),
        nervix_models::ConnectorOutcome::Transient
    );
    emitter.close().await.assured("the bound socket closes");
}

/// A loopback listener for a scripted peer, and the address the emitter dials to reach it.
async fn scripted_listener() -> (TcpListener, String) {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .assured("a loopback TCP port is available");
    let address = listener
        .local_addr()
        .assured("a bound listener has an address");
    (listener, format!("tcp://{address}"))
}

/// A peer whose handshake announces a `READY` larger than the client's `max_message_size` fails
/// the connect with the driver's refusal beneath the step, before anything is reserved for the
/// frame: a terabyte announced in a nine-byte header would abort the process if it were reserved.
#[nervix_primitives::test]
async fn a_connect_whose_peer_announces_a_handshake_above_max_message_size_fails_with_the_refusal()
{
    let (listener, address) = scripted_listener().await;
    let hostile = spawn(async move {
        let mut peer = ScriptedPeer::accept(&listener).await;
        peer.greet().await;
        peer.announce(AnnouncedFrame::Command, TERABYTE).await;
        peer.closed_within(READ_BOUND).await
    });

    let failure = connected(&[("addr", &address), ("max_message_size", "1024")])
        .await
        .err()
        .assured("a READY that announces a terabyte fails the connect");

    let shown = assert_driver_cause_beneath(
        &failure,
        &ZeroMqPushEmitterError::Connect {
            addr: address.clone(),
        },
    );
    assert!(
        shown.contains("exceeds the maximum message size of 1024 bytes"),
        "the driver's refusal names the limit: {shown}"
    );
    assert!(
        hostile.await.assured("the scripted peer's task completes"),
        "the emitter closes the connection whose handshake it refused"
    );
}

/// A peer that answers the handshake with a command the emitter cannot parse, an empty command
/// frame where its `READY` belongs, fails the connect with the driver's refusal beneath the step,
/// and the emitter closes that connection.
#[nervix_primitives::test]
async fn a_connect_whose_peer_answers_with_an_empty_command_fails_with_the_refusal() {
    let (listener, address) = scripted_listener().await;
    let hostile = spawn(async move {
        let mut peer = ScriptedPeer::accept(&listener).await;
        peer.greet().await;
        peer.send_command_frame(&[]).await;
        peer.closed_within(READ_BOUND).await
    });

    let failure = connected(&[("addr", &address), ("max_message_size", MESSAGE_SIZE)])
        .await
        .err()
        .assured("an empty command where the READY belongs fails the connect");

    assert_driver_cause_beneath(
        &failure,
        &ZeroMqPushEmitterError::Connect {
            addr: address.clone(),
        },
    );
    assert!(
        hostile.await.assured("the scripted peer's task completes"),
        "the emitter closes the connection whose handshake it could not parse"
    );
}

/// A peer that answers the handshake with a message of thousands of empty frames in one write,
/// where its `READY` belongs, fails the connect with the driver's refusal beneath the step. The
/// emitter decodes the frames one after another, so the thousands of frames one read holds never
/// deepen the stack of the task that connects.
#[nervix_primitives::test]
async fn a_connect_whose_peer_answers_with_thousands_of_empty_frames_fails_with_the_refusal() {
    let (listener, address) = scripted_listener().await;
    let hostile = spawn(async move {
        let mut peer = ScriptedPeer::accept(&listener).await;
        peer.greet().await;
        // 16,385 frames count 524,320 bytes, within the client's limit of 1 MiB.
        peer.send_empty_frames(16_384).await;
        peer.send_message_frame(false, &[]).await;
        peer.closed_within(READ_BOUND).await
    });

    let failure = connected(&[("addr", &address), ("max_message_size", MESSAGE_SIZE)])
        .await
        .err()
        .assured("a message where the READY belongs fails the connect");

    assert_driver_cause_beneath(
        &failure,
        &ZeroMqPushEmitterError::Connect {
            addr: address.clone(),
        },
    );
    assert!(
        hostile.await.assured("the scripted peer's task completes"),
        "the emitter closes the connection whose handshake it refused"
    );
}

/// A bound socket drops a peer whose handshake announces a `READY` larger than the client's
/// `max_message_size`, and keeps its socket for its other peers.
#[nervix_primitives::test]
async fn a_bound_socket_drops_a_peer_whose_handshake_announces_more_than_max_message_size() {
    let (listener, address) = scripted_listener().await;
    let bound = listener
        .local_addr()
        .assured("a bound listener has an address");
    drop(listener);
    let mut emitter = connected(&[
        ("addr", &address),
        ("max_message_size", "1024"),
        ("bind", "true"),
        ("handshake_timeout_ms", PEERS_GREET_WITHIN),
        ("max_connections", "16"),
    ])
    .await
    .assured("the released loopback port binds");
    let mut hostile = ScriptedPeer::connect(bound).await;
    hostile.greet().await;
    hostile.announce(AnnouncedFrame::Command, TERABYTE).await;

    assert!(
        hostile.closed_within(READ_BOUND).await,
        "the socket keeps the connection of a peer whose READY announced a terabyte"
    );
    assert!(
        !emitter.needs_resume(),
        "the emitter keeps its bound socket for its other peers"
    );
    emitter.close().await.assured("the bound socket closes");
}

/// Connects a PULL peer to a listening emitter at `address`, connecting again while the emitter's
/// socket closes its connections at once, as a ZeroMQ peer does by itself.
async fn admitted_puller(address: &str) -> PullSocket {
    timeout(READ_BOUND, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut puller = PullSocket::new();
            if puller.connect(address).await.is_ok() {
                return puller;
            }
        }
    })
    .await
    .assured("the emitter's socket admits the peer once it has room")
}

/// A listening emitter on a loopback port that was free when it bound, the address its peers
/// connect to, and its socket's monitor.
async fn listening_emitter(
    max_connections: &str,
) -> (
    ZeroMqPushEmitter,
    SocketAddr,
    impl Stream<Item = SocketEvent> + Unpin,
) {
    listening_emitter_greeted_within(max_connections, PEERS_GREET_WITHIN).await
}

/// A listening emitter that gives each peer `handshake_timeout_ms` to complete its handshake, the
/// address its peers connect to, and its socket's monitor.
async fn listening_emitter_greeted_within(
    max_connections: &str,
    handshake_timeout_ms: &str,
) -> (
    ZeroMqPushEmitter,
    SocketAddr,
    impl Stream<Item = SocketEvent> + Unpin,
) {
    let (listener, address) = scripted_listener().await;
    let bound = listener
        .local_addr()
        .assured("a bound listener has an address");
    drop(listener);
    let mut emitter = connected(&[
        ("addr", &address),
        ("max_message_size", "1024"),
        ("bind", "true"),
        ("handshake_timeout_ms", handshake_timeout_ms),
        ("max_connections", max_connections),
    ])
    .await
    .assured("the released loopback port binds");
    let events = emitter
        .socket
        .as_mut()
        .assured("a resumed emitter holds its socket")
        .monitor();
    (emitter, bound, events)
}

/// Waits until the emitter's socket has taken a peer it accepted into its round of peers, past
/// the connections it closed at once. A peer's own connect returns before that.
async fn registered(events: &mut (impl Stream<Item = SocketEvent> + Unpin)) {
    timeout(READ_BOUND, async {
        loop {
            match events.next().await {
                Some(SocketEvent::Accepted(..)) => return,
                Some(_) => {}
                None => panic!("the socket's monitor closed"),
            }
        }
    })
    .await
    .assured("the socket takes the peer it accepted");
}

/// A listening emitter holds at most its client's `max_connections`: one beyond them is closed
/// before the socket sends anything, and the peer it holds keeps receiving.
#[nervix_primitives::test]
async fn a_listening_emitter_closes_a_connection_beyond_max_connections_and_sends_to_its_peer() {
    let (mut emitter, bound, mut events) = listening_emitter("1").await;
    let mut held = admitted_puller(&format!("tcp://{bound}")).await;
    registered(&mut events).await;

    let mut extra = ScriptedPeer::connect(bound).await;

    assert_eq!(
        extra.bytes_until_closed(READ_BOUND).await,
        Some(0),
        "the socket answered a connection beyond its max_connections"
    );
    let outcome = publish(&mut emitter, 64).await;
    assert!(
        outcome.infrastructure_error.is_none(),
        "the held peer takes the message"
    );
    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    let message = timeout(READ_BOUND, held.recv())
        .await
        .assured("the held peer receives the message")
        .assured("the receive succeeds");
    assert_eq!(message.get(0).map(|frame| frame.len()), Some(64));
}

/// A peer that connects to a listening emitter and never sends its greeting is closed once the
/// client's `handshake_timeout_ms` has passed since its accept, having taken only the socket's own
/// greeting, and its place frees: a well-behaved peer then connects and receives.
#[nervix_primitives::test]
async fn a_listening_emitter_closes_a_peer_that_never_greets_at_its_handshake_timeout() {
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(300);
    /// The length of the ZMTP 3.0 greeting the socket sends first (RFC 23).
    const GREETING_BYTES: usize = 64;
    let (mut emitter, bound, mut events) = listening_emitter_greeted_within("1", "300").await;

    let connected = Instant::now();
    let mut silent = ScriptedPeer::connect(bound).await;
    assert_eq!(
        silent.bytes_until_closed(READ_BOUND).await,
        Some(GREETING_BYTES),
        "the socket keeps the connection of a peer that never greets"
    );
    assert!(
        connected.elapsed() >= HANDSHAKE_TIMEOUT,
        "the socket closed the connection after {:?}, before its handshake timeout",
        connected.elapsed()
    );

    let mut admitted = admitted_puller(&format!("tcp://{bound}")).await;
    registered(&mut events).await;
    let outcome = publish(&mut emitter, 64).await;
    assert!(
        outcome.infrastructure_error.is_none(),
        "the admitted peer takes the message"
    );
    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    let message = timeout(READ_BOUND, admitted.recv())
        .await
        .assured("the admitted peer receives the message")
        .assured("the receive succeeds");
    assert_eq!(message.get(0).map(|frame| frame.len()), Some(64));
}

/// A listening client that names no `handshake_timeout_ms`, or one that breaks the deadline rule,
/// never opens a socket: the open fails as invalid configuration.
#[nervix_primitives::test(start_paused = true)]
async fn a_listening_client_without_a_valid_handshake_timeout_never_opens() {
    let (_refusing, address) = refusing_address();
    let mut configs = vec![vec![
        ("addr", address.as_str()),
        ("max_message_size", MESSAGE_SIZE),
        ("bind", "true"),
        ("max_connections", "16"),
    ]];
    for value in ["0", "1s", ""] {
        configs.push(vec![
            ("addr", address.as_str()),
            ("max_message_size", MESSAGE_SIZE),
            ("bind", "true"),
            ("max_connections", "16"),
            ("handshake_timeout_ms", value),
        ]);
    }
    for config in configs {
        let failure = prepared(&config)
            .await
            .err()
            .assured("a listening client without a handshake deadline never opens a socket");
        assert_eq!(
            failure.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: ZEROMQ.keyword()
            },
            "{config:?}: {failure:?}"
        );
        assert!(
            failure.contains::<crate::ZeroMqAttachmentError>(),
            "{config:?}: the refusal names the attachment's key: {failure:?}"
        );
    }
}

/// A peer that leaves a listening emitter gives its place back at once, though the emitter sends
/// nothing in between, so the next peer connects and receives.
#[nervix_primitives::test]
async fn a_listening_emitter_admits_a_new_peer_once_one_leaves_without_a_send() {
    let (mut emitter, bound, mut events) = listening_emitter("1").await;
    let first = admitted_puller(&format!("tcp://{bound}")).await;
    registered(&mut events).await;
    drop(first);

    let mut second = admitted_puller(&format!("tcp://{bound}")).await;
    registered(&mut events).await;

    let outcome = publish(&mut emitter, 64).await;
    assert!(
        outcome.infrastructure_error.is_none(),
        "the new peer takes the message"
    );
    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    let message = timeout(READ_BOUND, second.recv())
        .await
        .assured("the new peer receives the message")
        .assured("the receive succeeds");
    assert_eq!(message.get(0).map(|frame| frame.len()), Some(64));
}
