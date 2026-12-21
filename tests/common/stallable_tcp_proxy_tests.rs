//! Regressions for the TCP proxy a scenario pauses or resets, and for the silent endpoint it stands
//! alone as.
//!
//! Layer: test harness.
//! - **Owns.** An echo dependency behind the proxy, a stand-in Pulsar broker that answers one topic
//!   lookup or writes the frames a test gives it, the clients that reach them, and when the
//!   dependency read what they wrote.
//! - **Depends on.** The stallable TCP proxy, Tokio's TCP sockets and codecs, the Pulsar frame
//!   codec and the primitives boundary's monotonic clock.
//! - **Must not know.** Scenario state or any connector's protocol beyond a Pulsar topic lookup and
//!   what a broker says of a producer it created or closed.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use futures_util::SinkExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, TcpSocket, TcpStream},
    stream::StreamExt as _,
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, timeout},
};
use pulsar::message::{
    Codec as PulsarCodec, Message as PulsarFrame,
    proto::{
        BaseCommand, CommandCloseProducer, CommandConnected, CommandLookupTopic,
        CommandLookupTopicResponse, CommandPing, CommandProducerSuccess,
        base_command::Type as CommandType,
        command_lookup_topic_response::LookupType as TopicLookupType,
    },
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_util::codec::Framed;

use crate::{
    port_pool::{PortPoolError, next_port, release_test_ports, reserve},
    stallable_tcp_proxy::{AcceptedConnection, DependencySide, StallableTcpProxy},
};

/// How long a test waits for an outcome the proxy must produce. Generous, because each wait ends
/// as soon as its outcome arrives.
const OUTCOME_BOUND: Duration = Duration::from_secs(30);

/// A dependency that echoes every byte it reads, and reports when it read them.
struct EchoDependency {
    address: SocketAddr,
    reads: mpsc::UnboundedReceiver<Instant>,
    task: JoinHandle<()>,
}

impl EchoDependency {
    async fn start() -> Self {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .assured("loopback has a free ephemeral port");
        let address = listener
            .local_addr()
            .assured("a bound listener knows its address");
        let (reported, reads) = mpsc::unbounded_channel();
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                nervix_primitives::task::spawn(Self::echo(stream, reported.clone()));
            }
        });
        Self {
            address,
            reads,
            task,
        }
    }

    async fn echo(mut stream: TcpStream, reported: mpsc::UnboundedSender<Instant>) {
        let mut chunk = [0_u8; 1024];
        loop {
            nervix_primitives::task::consume_budget().await;
            let length = match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(length) => length,
            };
            if reported.send(Instant::now()).is_err() {
                return;
            }
            let bytes = chunk
                .get(..length)
                .assured("a read returns at most as many bytes as its buffer holds");
            if stream.write_all(bytes).await.is_err() {
                return;
            }
        }
    }

    /// When the dependency next read bytes from one of its connections.
    async fn next_read(&mut self) -> Instant {
        timeout(OUTCOME_BOUND, self.reads.recv())
            .await
            .assured("the proxy carries a client's bytes to the dependency within the bound")
            .assured("the dependency keeps reporting while its accept loop runs")
    }

    async fn proxy(&self) -> StallableTcpProxy {
        StallableTcpProxy::start(self.address.ip().to_string(), self.address.port())
            .await
            .assured("loopback has a free ephemeral port for the proxy")
    }
}

impl Drop for EchoDependency {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn connect(proxy: &StallableTcpProxy) -> TcpStream {
    timeout(OUTCOME_BOUND, TcpStream::connect(proxy.local_addr()))
        .await
        .assured("a loopback listener accepts a connection within the bound")
        .assured("the proxy listens on its address")
}

async fn write(client: &mut TcpStream, bytes: &[u8]) {
    client
        .write_all(bytes)
        .await
        .assured("a loopback connection takes a short write into its socket buffer");
}

async fn read_echo(client: &mut TcpStream, expected: &[u8]) {
    let mut echoed = vec![0_u8; expected.len()];
    timeout(OUTCOME_BOUND, client.read_exact(&mut echoed))
        .await
        .assured("the proxy carries the echo back within the bound")
        .assured("the connection stays open while the proxy forwards it");
    assert_eq!(echoed, expected);
}

/// A client's read once the proxy closed its connection: end of stream, or a reset.
async fn read_closed(client: &mut TcpStream) {
    let mut byte = [0_u8; 1];
    let read = timeout(OUTCOME_BOUND, client.read(&mut byte))
        .await
        .assured("a reset connection closes within the bound");
    match read {
        Ok(length) => assert_eq!(length, 0, "a reset connection carries nothing more"),
        Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
    }
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_proxy_carries_bytes_both_ways() {
    let mut dependency = EchoDependency::start().await;
    let proxy = dependency.proxy().await;
    let mut client = connect(&proxy).await;

    write(&mut client, b"carried").await;

    dependency.next_read().await;
    read_echo(&mut client, b"carried").await;
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_proxy_holds_bytes_until_it_resumes() {
    let mut dependency = EchoDependency::start().await;
    let proxy = dependency.proxy().await;
    let mut open = connect(&proxy).await;
    write(&mut open, b"before").await;
    dependency.next_read().await;
    read_echo(&mut open, b"before").await;

    proxy.set_paused(true);
    write(&mut open, b"held").await;
    // A connection accepted while the proxy is paused is held the same way.
    let mut late = connect(&proxy).await;
    write(&mut late, b"late").await;
    proxy.accepted_at_least(2).await;
    let resumed = Instant::now();
    proxy.set_paused(false);

    // Nothing a client wrote while the proxy was paused reached the dependency before it resumed.
    let first = dependency.next_read().await;
    let second = dependency.next_read().await;
    assert!(first >= resumed, "a paused proxy forwarded bytes");
    assert!(second >= resumed, "a paused proxy forwarded bytes");
    read_echo(&mut open, b"held").await;
    read_echo(&mut late, b"late").await;
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn resetting_closes_forwarded_connections_and_the_proxy_keeps_listening() {
    let mut dependency = EchoDependency::start().await;
    let proxy = dependency.proxy().await;
    let mut forwarded = connect(&proxy).await;
    write(&mut forwarded, b"open").await;
    dependency.next_read().await;
    read_echo(&mut forwarded, b"open").await;

    let (reset, mut after) =
        tokio::join!(proxy.reset_and_wait_for_replacement(OUTCOME_BOUND), async {
            read_closed(&mut forwarded).await;
            connect(&proxy).await
        });
    reset.assured("reset observes the prior connection ending and the client reconnecting");
    let connections = proxy.accepted_connections();
    let [before, replacement] = connections.as_slice() else {
        panic!("the reset has one ended connection and one replacement: {connections:?}");
    };
    assert!(before.ended_at.is_some());
    assert!(replacement.ended_at.is_none());
    write(&mut after, b"after").await;
    dependency.next_read().await;
    read_echo(&mut after, b"after").await;
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reset_while_paused_ends_every_held_connection_before_it_returns() {
    let mut dependency = EchoDependency::start().await;
    let proxy = dependency.proxy().await;
    let mut held = connect(&proxy).await;
    write(&mut held, b"open").await;
    dependency.next_read().await;
    read_echo(&mut held, b"open").await;

    proxy.set_paused(true);
    write(&mut held, b"abandoned").await;
    proxy
        .reset_and_wait_for_ends(OUTCOME_BOUND)
        .await
        .assured("reset observes every connection it held ending");

    // The connection's forwarding has ended, so nothing it held can reach the dependency once the
    // proxy forwards again.
    let connections = proxy.accepted_connections();
    let [ended] = connections.as_slice() else {
        panic!("the reset ends the one connection the proxy held: {connections:?}");
    };
    assert!(ended.ended_at.is_some());
    read_closed(&mut held).await;

    proxy.set_paused(false);
    let mut after = connect(&proxy).await;
    write(&mut after, b"after").await;
    dependency.next_read().await;
    read_echo(&mut after, b"after").await;
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pulsar_stall_waits_for_the_ready_reply_to_reach_the_client() {
    let PulsarConnection {
        proxy,
        mut broker,
        mut client,
        _port,
    } = PulsarConnection::open().await;
    let stall = proxy.stall_pulsar_after_producer_ready(OUTCOME_BOUND);
    tokio::pin!(stall);
    assert!(
        futures_util::poll!(&mut stall).is_pending(),
        "the stall must not hold producer creation before its reply"
    );
    let reply = PulsarFrame {
        command: BaseCommand {
            r#type: i32::from(CommandType::ProducerSuccess),
            producer_success: Some(CommandProducerSuccess {
                request_id: 7,
                producer_name: "fixture-producer".to_string(),
                producer_ready: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        },
        payload: None,
    };
    broker
        .send(reply.clone())
        .await
        .assured("the broker answers creation");
    let held = stall
        .as_mut()
        .await
        .assured("the established producer's connection may be stalled");
    assert_eq!(held, 1, "the stall holds the producer's connection");
    let observed = timeout(OUTCOME_BOUND, client.next())
        .await
        .assured("the creation reply precedes the stall")
        .assured("the proxy remains connected")
        .assured("the reply remains a complete frame");
    assert_eq!(observed.command, reply.command);
}

/// A Pulsar stall holds only the connection a producer was created on. The client's other
/// connection, such as the one it looks topics up on, and every later one are forwarded as before,
/// and nothing the client writes on the held one reaches the broker before a reset ends it.
#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pulsar_stall_holds_only_the_connection_its_producer_was_created_on() {
    let port = BrokerPort(crate::port_pool::next_port().assured("the broker reserves its port"));
    let broker = TcpListener::bind((Ipv4Addr::LOCALHOST, port.0))
        .await
        .assured("the stand-in broker binds");
    let address = broker
        .local_addr()
        .assured("the bound broker has an address");
    let proxy = StallableTcpProxy::start_pulsar(address.ip().to_string(), address.port())
        .await
        .assured("the Pulsar proxy starts");
    let lookups = TcpStream::connect(proxy.local_addr())
        .await
        .assured("the lookup connection reaches the proxy");
    let (lookups_upstream, _) = broker
        .accept()
        .await
        .assured("the proxy connects the lookups upstream");
    let producing = TcpStream::connect(proxy.local_addr())
        .await
        .assured("the producer's connection reaches the proxy");
    let (producing_upstream, _) = broker
        .accept()
        .await
        .assured("the proxy connects the producer upstream");
    let mut lookups = Framed::new(lookups, PulsarCodec::default());
    let mut lookups_upstream = Framed::new(lookups_upstream, PulsarCodec::default());
    let mut producing = Framed::new(producing, PulsarCodec::default());
    let mut producing_upstream = Framed::new(producing_upstream, PulsarCodec::default());
    producing_upstream
        .send(PulsarFrame {
            command: BaseCommand {
                r#type: i32::from(CommandType::ProducerSuccess),
                producer_success: Some(CommandProducerSuccess {
                    request_id: 7,
                    producer_name: "fixture-producer".to_string(),
                    producer_ready: Some(true),
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        })
        .await
        .assured("the broker answers creation");
    timeout(OUTCOME_BOUND, producing.next())
        .await
        .assured("the creation reply reaches the client")
        .assured("the proxy remains connected")
        .assured("the reply remains a complete frame");

    let held = proxy
        .stall_pulsar_after_producer_ready(OUTCOME_BOUND)
        .await
        .assured("the producer's connection may be stalled");
    assert_eq!(held, 1, "the stall holds the producer's connection alone");

    let ping = || PulsarFrame {
        command: BaseCommand {
            r#type: i32::from(CommandType::Ping),
            ping: Some(CommandPing {}),
            ..Default::default()
        },
        payload: None,
    };
    lookups
        .send(ping())
        .await
        .assured("the client writes a ping");
    let forwarded = timeout(OUTCOME_BOUND, lookups_upstream.next())
        .await
        .assured("the lookup connection forwards within the bound")
        .assured("the lookup connection stays open")
        .assured("the ping remains a complete frame");
    assert!(forwarded.command.ping.is_some());

    // A connection the client opens after the stall began is forwarded as well.
    let later = TcpStream::connect(proxy.local_addr())
        .await
        .assured("a later connection reaches the proxy");
    proxy
        .accepted_beyond_stall(OUTCOME_BOUND)
        .await
        .assured("the proxy accepts a connection after the stall");
    let (later_upstream, _) = broker
        .accept()
        .await
        .assured("the proxy connects the later connection upstream");
    let mut later = Framed::new(later, PulsarCodec::default());
    let mut later_upstream = Framed::new(later_upstream, PulsarCodec::default());
    later.send(ping()).await.assured("the client writes a ping");
    let carried = timeout(OUTCOME_BOUND, later_upstream.next())
        .await
        .assured("the later connection forwards within the bound")
        .assured("the later connection stays open")
        .assured("the ping remains a complete frame");
    assert!(carried.command.ping.is_some());

    producing
        .send(ping())
        .await
        .assured("the client's write fits its socket buffer");
    proxy.reset_connections();
    let after_reset = timeout(OUTCOME_BOUND, producing_upstream.next())
        .await
        .assured("the reset reaches the broker's side within the bound");
    assert!(
        after_reset.is_none_or(|frame| frame.is_err()),
        "nothing the client wrote on the stalled connection reached the broker"
    );
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_endpoint_accepts_every_connection_and_holds_it_until_reset() {
    let endpoint = StallableTcpProxy::silent()
        .await
        .assured("loopback has a free ephemeral port for the endpoint");
    let mut first = connect(&endpoint).await;
    write(&mut first, b"unanswered").await;
    let mut second = connect(&endpoint).await;
    endpoint.accepted_at_least(2).await;

    endpoint.reset_connections();

    read_closed(&mut first).await;
    read_closed(&mut second).await;
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_endpoint_records_when_it_accepted_each_connection_in_order() {
    let endpoint = StallableTcpProxy::silent()
        .await
        .assured("loopback has a free ephemeral port for the endpoint");
    let before = Instant::now();
    let _first = connect(&endpoint).await;
    endpoint.accepted_at_least(1).await;
    let _second = connect(&endpoint).await;
    endpoint.accepted_at_least(2).await;

    let first = endpoint
        .accepted_at(0)
        .assured("the endpoint recorded the connection it accepted first");
    let second = endpoint
        .accepted_at(1)
        .assured("the endpoint recorded the connection it accepted second");
    assert!(
        before <= first,
        "a connection was recorded before it was opened"
    );
    assert!(
        first <= second,
        "the endpoint recorded its connections out of order"
    );
    assert_eq!(endpoint.accepted_at(2), None);
}

/// The connections `proxy` accepted, once it has recorded the end of the first.
async fn first_connection_ended(proxy: &StallableTcpProxy) -> Vec<AcceptedConnection> {
    loop {
        nervix_primitives::task::consume_budget().await;
        let connections = proxy.accepted_connections();
        if let Some(first) = connections.first()
            && first.ended_at.is_some()
        {
            return connections;
        }
        nervix_primitives::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether the harness pool holds `port` for an owner: a draw that only ever lands on it misses
/// until the pool reports itself exhausted. A port the pool does not hold is reserved by the draw
/// and given straight back.
fn pool_holds(port: u16) -> bool {
    match reserve(1, || Ok(port)) {
        Ok(drawn) => {
            release_test_ports(&drawn);
            false
        }
        Err(PortPoolError::Exhausted { .. }) => true,
        Err(PortPoolError::Draw(error)) => {
            panic!("a draw that only names one port has no draw to fail: {error}")
        }
    }
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_endpoint_listens_on_a_port_the_pool_holds_for_it_until_it_stops() {
    let dependency = EchoDependency::start().await;
    let proxy = dependency.proxy().await;
    let silent = StallableTcpProxy::silent()
        .await
        .assured("the pool has a free port for the endpoint");
    let ports = [proxy.local_port(), silent.local_port()];

    // A port another scenario's peers may still dial stays in the pool until nothing can, so an
    // endpoint that counts its client's connections must never be handed one.
    for port in ports {
        assert!(
            pool_holds(port),
            "an endpoint listens on port {port}, which the harness pool does not hold for it"
        );
    }

    drop(proxy);
    drop(silent);
    for port in ports {
        assert!(
            !pool_holds(port),
            "a stopped endpoint still holds port {port} in the harness pool"
        );
    }
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_endpoint_records_each_connections_peer_and_when_it_ended() {
    let dependency = EchoDependency::start().await;
    let proxy = dependency.proxy().await;
    let mut closing = connect(&proxy).await;
    let kept = connect(&proxy).await;
    proxy.accepted_at_least(2).await;
    let closing_peer = closing
        .local_addr()
        .assured("a connected socket knows its local address");
    let kept_peer = kept
        .local_addr()
        .assured("a connected socket knows its local address");

    closing
        .shutdown()
        .await
        .assured("a loopback connection shuts its write side down");
    drop(closing);
    let connections = timeout(OUTCOME_BOUND, first_connection_ended(&proxy))
        .await
        .assured("the proxy records a closed connection's end within the bound");

    let [first, second] = connections.as_slice() else {
        panic!("the proxy accepted exactly two connections: {connections:?}");
    };
    assert_eq!(
        first.peer, closing_peer,
        "the first record names its client"
    );
    assert_eq!(second.peer, kept_peer, "the second record names its client");
    let first_ended = first
        .ended_at
        .assured("the wait above returned once the first connection had ended");
    assert!(
        first.accepted_at <= first_ended,
        "a connection ended before it was accepted"
    );
    assert_eq!(
        second.ended_at, None,
        "a connection its client keeps open has not ended"
    );
    drop(kept);
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timed_pause_resumes_the_proxy_once_its_duration_passes() {
    let mut dependency = EchoDependency::start().await;
    let proxy = dependency.proxy().await;
    let mut client = connect(&proxy).await;
    proxy.accepted_at_least(1).await;

    proxy.set_paused(true);
    let resumed = nervix_primitives::task::spawn(proxy.resume_after(Duration::from_millis(200)));
    write(&mut client, b"held").await;

    let resumed_at = timeout(OUTCOME_BOUND, resumed)
        .await
        .assured("a timed pause ends within the bound")
        .assured("the timed pause's task does not panic")
        .assured("the proxy keeps running until the pause ends");
    // The bytes written while the proxy was paused reached the dependency only once it resumed.
    let read_at = dependency.next_read().await;
    assert!(read_at >= resumed_at, "a paused proxy forwarded bytes");
    read_echo(&mut client, b"held").await;
}

/// A stand-in Pulsar broker that answers the first frame a client sends with a topic lookup answer
/// naming the broker itself.
async fn answer_one_lookup(broker: TcpListener, broker_url: String) {
    let (stream, _) = broker
        .accept()
        .await
        .assured("the proxy connects to the broker on the client's behalf");
    let mut frames = Framed::new(stream, PulsarCodec::default());
    let request = timeout(OUTCOME_BOUND, frames.next())
        .await
        .assured("the client's lookup reaches the broker within the bound")
        .assured("the proxy forwards the client's frame before it closes")
        .assured("the proxy carries the client's frame unchanged");
    let request_id = request
        .command
        .lookup_topic
        .assured("the client sends a topic lookup")
        .request_id;
    let answer = PulsarFrame {
        command: BaseCommand {
            r#type: i32::from(CommandType::LookupResponse),
            lookup_topic_response: Some(CommandLookupTopicResponse {
                broker_service_url: Some(broker_url),
                response: Some(i32::from(TopicLookupType::Connect)),
                request_id,
                authoritative: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        },
        payload: None,
    };
    frames
        .send(answer)
        .await
        .assured("the proxy reads the broker's answer while the client waits for it");
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pulsar_proxy_advertises_itself_in_topic_lookup_answers() {
    let broker = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .assured("loopback has a free ephemeral port");
    let broker_address = broker
        .local_addr()
        .assured("a bound listener knows its address");
    let answering = nervix_primitives::task::spawn(answer_one_lookup(
        broker,
        format!("pulsar://{broker_address}"),
    ));
    let proxy =
        StallableTcpProxy::start_pulsar(broker_address.ip().to_string(), broker_address.port())
            .await
            .assured("loopback has a free ephemeral port for the proxy");
    let stream = timeout(
        OUTCOME_BOUND,
        TcpStream::connect((Ipv4Addr::LOCALHOST, proxy.local_port())),
    )
    .await
    .assured("a loopback listener accepts a connection within the bound")
    .assured("the proxy listens on its port");
    let mut client = Framed::new(stream, PulsarCodec::default());

    let lookup = PulsarFrame {
        command: BaseCommand {
            r#type: i32::from(CommandType::Lookup),
            lookup_topic: Some(CommandLookupTopic {
                topic: "persistent://public/default/stalled".to_string(),
                request_id: 7,
                authoritative: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        },
        payload: None,
    };
    client
        .send(lookup)
        .await
        .assured("a loopback connection takes a short write into its socket buffer");
    let answer = timeout(OUTCOME_BOUND, client.next())
        .await
        .assured("the broker's answer reaches the client within the bound")
        .assured("the proxy forwards the answer before it closes")
        .assured("the proxy re-encodes the answer as a Pulsar frame");

    // The client's next connection goes to the proxy, so it stays behind the same pause gate.
    let answered = answer
        .command
        .lookup_topic_response
        .assured("the broker answered with a topic lookup response");
    assert_eq!(answered.request_id, 7);
    assert_eq!(
        answered.broker_service_url,
        Some(format!("pulsar://{}", proxy.local_addr()))
    );
    answering
        .await
        .assured("the stand-in broker answers without panicking");
}

/// The port of a stand-in broker, held from the pool until the test ends.
struct BrokerPort(u16);

impl Drop for BrokerPort {
    fn drop(&mut self) {
        release_test_ports(&[self.0]);
    }
}

/// One client connected through a Pulsar proxy to a stand-in broker, which writes what its test
/// gives it.
struct PulsarConnection {
    proxy: StallableTcpProxy,
    broker: Framed<TcpStream, PulsarCodec>,
    client: Framed<TcpStream, PulsarCodec>,
    _port: BrokerPort,
}

impl PulsarConnection {
    async fn open() -> Self {
        let port =
            BrokerPort(crate::port_pool::next_port().assured("the broker reserves its port"));
        let broker = TcpListener::bind((Ipv4Addr::LOCALHOST, port.0))
            .await
            .assured("the stand-in broker binds");
        let address = broker
            .local_addr()
            .assured("the bound broker has an address");
        let proxy = StallableTcpProxy::start_pulsar(address.ip().to_string(), address.port())
            .await
            .assured("the Pulsar proxy starts");
        let client = TcpStream::connect(proxy.local_addr())
            .await
            .assured("the client connects to the proxy");
        let (upstream, _) = broker.accept().await.assured("the proxy connects upstream");
        Self {
            proxy,
            broker: Framed::new(upstream, PulsarCodec::default()),
            client: Framed::new(client, PulsarCodec::default()),
            _port: port,
        }
    }
}

/// A scenario writes its next record only once its client can know that the broker closed the
/// producer, so the close counts from when the proxy wrote it to a client that is still connected.
#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pulsar_producer_close_is_observed_once_it_reached_a_connected_client() {
    let PulsarConnection {
        proxy,
        mut broker,
        mut client,
        _port,
    } = PulsarConnection::open().await;
    let closed = proxy.pulsar_producer_closed(OUTCOME_BOUND);
    tokio::pin!(closed);
    assert!(
        futures_util::poll!(&mut closed).is_pending(),
        "the broker closed no producer yet"
    );

    let close = PulsarFrame {
        command: BaseCommand {
            r#type: i32::from(CommandType::CloseProducer),
            close_producer: Some(CommandCloseProducer {
                producer_id: 3,
                request_id: u64::MAX,
            }),
            ..Default::default()
        },
        payload: None,
    };
    broker
        .send(close.clone())
        .await
        .assured("the broker closes the producer");
    closed
        .as_mut()
        .await
        .assured("the close reaches the connected client");
    let observed = timeout(OUTCOME_BOUND, client.next())
        .await
        .assured("the close was written to the client")
        .assured("the proxy remains connected")
        .assured("the close remains a complete frame");
    assert_eq!(
        observed.command, close.command,
        "a close retains every command field"
    );

    drop(client);
    drop(broker);
    timeout(OUTCOME_BOUND, first_connection_ended(&proxy))
        .await
        .assured("the proxy records the end of a connection both peers closed");
    assert!(
        proxy.pulsar_producer_closed(Duration::ZERO).await.is_err(),
        "a client that left has no producer to register again"
    );
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pulsar_pause_waits_for_the_ready_reply_to_reach_the_client() {
    let PulsarConnection {
        proxy,
        mut broker,
        mut client,
        _port,
    } = PulsarConnection::open().await;
    let pause = proxy.pause_pulsar_after_producer_ready(OUTCOME_BOUND);
    tokio::pin!(pause);
    assert!(
        futures_util::poll!(&mut pause).is_pending(),
        "the fault must not pause producer creation before its reply"
    );
    for ready in [false, true] {
        let reply = PulsarFrame {
            command: BaseCommand {
                r#type: i32::from(CommandType::ProducerSuccess),
                producer_success: Some(CommandProducerSuccess {
                    request_id: 7,
                    producer_name: "fixture-producer".to_string(),
                    producer_ready: Some(ready),
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        };
        broker
            .send(reply.clone())
            .await
            .assured("the broker answers creation");
        if ready {
            pause
                .as_mut()
                .await
                .assured("the established producer may be paused");
        }
        let observed = timeout(OUTCOME_BOUND, client.next())
            .await
            .assured("the creation reply precedes the pause")
            .assured("the proxy remains connected")
            .assured("the reply remains a complete frame");
        assert_eq!(
            observed.command, reply.command,
            "producer creation retains every command field"
        );
        assert!(
            observed.payload.is_none(),
            "a creation reply has no payload"
        );
        if !ready {
            assert!(
                futures_util::poll!(&mut pause).is_pending(),
                "a queued producer has not become ready"
            );
        }
    }
}

/// An armed cut forwards exactly the bytes it allows and then ends the dependency's stream after
/// them, resets the client that wrote past it, and leaves the connections opened after it alone.
#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_armed_cut_forwards_its_bytes_then_resets_one_connection() {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .assured("loopback has a free ephemeral port");
    let address = listener
        .local_addr()
        .assured("a bound listener knows its address");
    let (recorded, mut recordings) = mpsc::unbounded_channel();
    let dependency = nervix_primitives::task::spawn(async move {
        let (mut cut, _) = listener
            .accept()
            .await
            .assured("the proxy forwards the first connection");
        let mut bytes = Vec::new();
        cut.read_to_end(&mut bytes)
            .await
            .assured("the cut ends the dependency's stream in order");
        recorded
            .send(bytes)
            .assured("the test waits for what the dependency read");
        let (mut later, _) = listener
            .accept()
            .await
            .assured("the proxy forwards a connection opened after the cut");
        let mut chunk = [0_u8; 5];
        later
            .read_exact(&mut chunk)
            .await
            .assured("the later client writes five bytes");
        later
            .write_all(&chunk)
            .await
            .assured("the later client reads its echo");
    });
    let proxy = StallableTcpProxy::start(address.ip().to_string(), address.port())
        .await
        .assured("loopback has a free ephemeral port for the proxy");
    proxy.cut_after(5, DependencySide::Ends);
    let mut client = connect(&proxy).await;

    // However the proxy's reads split them, the cut lets exactly five of these bytes through.
    write(&mut client, b"abc").await;
    write(&mut client, b"defg").await;

    proxy
        .cut_fired(OUTCOME_BOUND)
        .await
        .assured("the client wrote past the armed cut");
    let read = timeout(OUTCOME_BOUND, recordings.recv())
        .await
        .assured("the dependency's stream ends within the bound")
        .assured("the dependency reports what it read");
    assert_eq!(read, b"abcde");
    read_closed(&mut client).await;
    let mut later = connect(&proxy).await;
    write(&mut later, b"after").await;
    read_echo(&mut later, b"after").await;
    timeout(OUTCOME_BOUND, dependency)
        .await
        .assured("the dependency finishes within the bound")
        .assured("the dependency task does not panic");
}

/// What the dependency of
/// [`an_armed_cut_can_spare_the_dependency_whose_stream_then_ends_with_the_proxy`] saw, in order.
#[derive(Debug, PartialEq, Eq)]
enum SparedDependency {
    /// It read these bytes on the connection the proxy cut.
    Read(Vec<u8>),
    /// It answered a client that connected after the cut.
    AnsweredLaterClient,
    /// The connection the proxy cut ended on its side.
    Ended,
}

/// An armed cut that spares the dependency resets the client in the same way, but the dependency
/// sees no end of its stream before the proxy stops: it keeps its connection while a client that
/// connected after the cut is served.
#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_armed_cut_can_spare_the_dependency_whose_stream_then_ends_with_the_proxy() {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .assured("loopback has a free ephemeral port");
    let address = listener
        .local_addr()
        .assured("a bound listener knows its address");
    let (seen, mut sightings) = mpsc::unbounded_channel();
    let dependency = nervix_primitives::task::spawn(async move {
        let (mut spared, _) = listener
            .accept()
            .await
            .assured("the proxy forwards the first connection");
        let mut bytes = vec![0_u8; 5];
        spared
            .read_exact(&mut bytes)
            .await
            .assured("the proxy forwards the bytes before the cut");
        let later_seen = seen.clone();
        let ending = nervix_primitives::task::spawn(async move {
            seen.send(SparedDependency::Read(bytes))
                .assured("the test collects what the dependency saw");
            let past_the_cut = spared
                .read(&mut [0_u8; 1])
                .await
                .assured("the proxy ends the spared side in order");
            assert_eq!(past_the_cut, 0, "the proxy forwards no byte past the cut");
            seen.send(SparedDependency::Ended)
                .assured("the test collects what the dependency saw");
        });
        let (mut later, _) = listener
            .accept()
            .await
            .assured("the proxy forwards a connection opened after the cut");
        let mut chunk = [0_u8; 5];
        later
            .read_exact(&mut chunk)
            .await
            .assured("the later client writes five bytes");
        later_seen
            .send(SparedDependency::AnsweredLaterClient)
            .assured("the test collects what the dependency saw");
        later
            .write_all(&chunk)
            .await
            .assured("the later client reads its echo");
        ending
            .await
            .assured("the spared connection's task does not panic");
    });
    let proxy = StallableTcpProxy::start(address.ip().to_string(), address.port())
        .await
        .assured("loopback has a free ephemeral port for the proxy");
    proxy.cut_after(5, DependencySide::StaysOpen);
    let mut client = connect(&proxy).await;

    write(&mut client, b"abc").await;
    write(&mut client, b"defg").await;

    proxy
        .cut_fired(OUTCOME_BOUND)
        .await
        .assured("the client wrote past the armed cut");
    read_closed(&mut client).await;
    let mut later = connect(&proxy).await;
    write(&mut later, b"after").await;
    read_echo(&mut later, b"after").await;
    drop(proxy);
    timeout(OUTCOME_BOUND, dependency)
        .await
        .assured("the dependency finishes within the bound once the proxy stopped")
        .assured("the dependency task does not panic");
    let mut seen_in_order = Vec::new();
    while let Some(sighting) = sightings.recv().await {
        nervix_primitives::task::consume_budget().await;
        seen_in_order.push(sighting);
    }
    assert_eq!(
        seen_in_order,
        [
            SparedDependency::Read(b"abcde".to_vec()),
            SparedDependency::AnsweredLaterClient,
            SparedDependency::Ended,
        ]
    );
}

/// A proxy that waits for its dependency holds a client it accepted while the dependency refused
/// connections, and forwards it once the dependency listens; a proxy that does not wait closes such
/// a client's connection at once.
#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_proxy_holds_a_client_until_its_dependency_listens() {
    let port = next_port().assured("the pool has a free port for the dependency");
    let plain = StallableTcpProxy::start(Ipv4Addr::LOCALHOST.to_string(), port)
        .await
        .assured("the pool has a free port for the proxy");
    let mut dropped = connect(&plain).await;
    read_closed(&mut dropped).await;

    let waiting = StallableTcpProxy::start_waiting_for_dependency(
        Ipv4Addr::LOCALHOST.to_string(),
        port,
        OUTCOME_BOUND,
    )
    .await
    .assured("the pool has a free port for the proxy");
    let mut held = connect(&waiting).await;
    write(&mut held, b"early").await;
    waiting.accepted_at_least(1).await;
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
        .await
        .assured("the pool holds the dependency's port for it");
    let dependency = nervix_primitives::task::spawn(async move {
        let (mut stream, _) = listener
            .accept()
            .await
            .assured("the waiting proxy connects once the dependency listens");
        let mut chunk = [0_u8; 5];
        stream
            .read_exact(&mut chunk)
            .await
            .assured("the held client's bytes reach the dependency");
        stream
            .write_all(&chunk)
            .await
            .assured("the held client reads its echo");
    });

    read_echo(&mut held, b"early").await;
    timeout(OUTCOME_BOUND, dependency)
        .await
        .assured("the dependency finishes within the bound")
        .assured("the dependency task does not panic");
    release_test_ports(&[port]);
}

/// The maximum message size the scripted broker announces on every connection.
const BROKER_MAX_MESSAGE_SIZE: i32 = 5 * 1024 * 1024;

/// A broker that greets every connection with its handshake answer, announcing
/// [`BROKER_MAX_MESSAGE_SIZE`], and then holds it.
async fn greet_every_connection(broker: TcpListener) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let Ok((stream, _)) = broker.accept().await else {
            return;
        };
        nervix_primitives::task::spawn(async move {
            let mut frames = Framed::new(stream, PulsarCodec::default());
            let connected = PulsarFrame {
                command: BaseCommand {
                    r#type: i32::from(CommandType::Connected),
                    connected: Some(CommandConnected {
                        server_version: "scripted".to_string(),
                        protocol_version: Some(12),
                        max_message_size: Some(BROKER_MAX_MESSAGE_SIZE),
                    }),
                    ..Default::default()
                },
                payload: None,
            };
            if frames.send(connected).await.is_err() {
                return;
            }
            while let Some(Ok(_)) = frames.next().await {
                nervix_primitives::task::consume_budget().await;
            }
        });
    }
}

/// The maximum message size the handshake answer a new client connection receives announces.
async fn announced_max_message_size(proxy: &StallableTcpProxy) -> Option<i32> {
    let stream = timeout(
        OUTCOME_BOUND,
        TcpStream::connect((Ipv4Addr::LOCALHOST, proxy.local_port())),
    )
    .await
    .assured("a loopback listener accepts a connection within the bound")
    .assured("the proxy listens on its port");
    let mut client = Framed::new(stream, PulsarCodec::default());
    let connected = timeout(OUTCOME_BOUND, client.next())
        .await
        .assured("the broker's handshake answer reaches the client within the bound")
        .assured("the proxy forwards the broker's answer before it closes")
        .assured("the proxy carries the broker's frame whole");
    connected
        .command
        .connected
        .assured("the broker answers with its handshake")
        .max_message_size
}

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pulsar_proxy_announces_the_maximum_message_size_its_scenario_sets() {
    let broker = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .assured("loopback has a free ephemeral port");
    let broker_address = broker
        .local_addr()
        .assured("a bound listener knows its address");
    let greeting = nervix_primitives::task::spawn(greet_every_connection(broker));
    let proxy =
        StallableTcpProxy::start_pulsar(broker_address.ip().to_string(), broker_address.port())
            .await
            .assured("loopback has a free ephemeral port for the proxy");

    assert_eq!(
        announced_max_message_size(&proxy).await,
        Some(BROKER_MAX_MESSAGE_SIZE)
    );
    proxy.announce_pulsar_max_message_size(Some(1024));
    assert_eq!(announced_max_message_size(&proxy).await, Some(1024));
    proxy.announce_pulsar_max_message_size(None);
    assert_eq!(
        announced_max_message_size(&proxy).await,
        Some(BROKER_MAX_MESSAGE_SIZE)
    );
    greeting.abort();
}

/// What the dependency sends each connection it accepts.
const SENT: usize = 8 * 1024 * 1024;

/// The most the proxy may deliver to a client that reads nothing: well above the two 64 KiB
/// buffers, which the kernel doubles, and an eighth of what the dependency sends.
const HELD_AT_MOST: u64 = 1024 * 1024;

/// Waits until the proxy counted at least `bytes` delivered to its clients. The proxy counts a
/// write once it returns, so the count can trail what a client already read.
async fn delivered_at_least(proxy: &StallableTcpProxy, bytes: u64) {
    loop {
        nervix_primitives::task::consume_budget().await;
        if proxy.delivered_bytes() >= bytes {
            return;
        }
        nervix_primitives::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The socket buffer both the proxy's connections to its client and the client itself use.
const SMALL_BUFFER: u32 = 64 * 1024;

#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proxy_that_sends_through_a_small_buffer_delivers_only_what_its_client_takes() {
    let dependency = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .assured("loopback has a free ephemeral port");
    let dependency_address = dependency
        .local_addr()
        .assured("a bound listener knows its address");
    let sending = nervix_primitives::task::spawn(async move {
        let (mut stream, _) = dependency
            .accept()
            .await
            .assured("the proxy connects to its dependency for its client");
        stream
            .write_all(&vec![7_u8; SENT])
            .await
            .assured("the client takes every byte once it reads");
        // The connection stays open until the test ends, so the client's reads end with the
        // bytes, not with a close.
        std::future::pending::<()>().await;
    });
    let proxy = StallableTcpProxy::start_with_send_buffer(
        dependency_address.ip().to_string(),
        dependency_address.port(),
        SMALL_BUFFER,
    )
    .await
    .assured("loopback has a free ephemeral port for the proxy");
    let socket = TcpSocket::new_v4().assured("the host opens a loopback socket");
    socket
        .set_recv_buffer_size(SMALL_BUFFER)
        .assured("a loopback socket takes a small receive buffer");
    let mut client = timeout(OUTCOME_BOUND, socket.connect(proxy.local_addr()))
        .await
        .assured("a loopback listener accepts a connection within the bound")
        .assured("the proxy listens on its address");

    // The client reads nothing: what reaches it stops at its buffer and the proxy's.
    timeout(OUTCOME_BOUND, delivered_at_least(&proxy, 1))
        .await
        .assured("the proxy delivers to a connected client within the bound");
    let sampled = Instant::now();
    while sampled.elapsed() < Duration::from_millis(500) {
        nervix_primitives::task::consume_budget().await;
        let delivered = proxy.delivered_bytes();
        assert!(
            delivered <= HELD_AT_MOST,
            "the proxy delivered {delivered} bytes to a client that reads nothing"
        );
        nervix_primitives::time::sleep(Duration::from_millis(20)).await;
    }

    let mut received = vec![0_u8; SENT];
    timeout(OUTCOME_BOUND, client.read_exact(&mut received))
        .await
        .assured("the client reads every byte within the bound")
        .assured("the proxy forwards every byte the dependency sent");
    let sent = u64::try_from(SENT).assured("8 MiB fits u64");
    timeout(OUTCOME_BOUND, delivered_at_least(&proxy, sent))
        .await
        .assured("the proxy counts every byte it delivered within the bound");
    assert_eq!(proxy.delivered_bytes(), sent);
    sending.abort();
}
