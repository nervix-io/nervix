//! A stand-in for a RabbitMQ broker that answers each step of a connection as a test scripts it.
//!
//! Layer: test harness.
//! - **Owns.** The AMQP frames of a login, a channel, a passive lookup and a consumer, which of them
//!   a script refuses or leaves unanswered, and observing that the client ended its connection.
//! - **Depends on.** Lapin's AMQP method codec, loopback sockets and the node resolver's literal
//!   addresses.
//! - **Must not know.** What an answer means to an entity or to the host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "scripts a broker for the crate's owner checks")
)]

use std::{net::SocketAddr, time::Duration};

use lapin::{
    protocol::{
        AMQPClass, basic, channel, confirm, connection, exchange, gen_class, parse_class, queue,
    },
    types::{FieldTable, ShortString},
};
use meticulous::ResultExt as _;
use nervix_dns::{DnsConfiguration, DnsResolver, DnsSettings, NameServers};
use nervix_models::ClientConfigEntry;
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, Notify},
    task::JoinHandle,
    time::timeout,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// How long a check waits for something the stand-in does as soon as it is asked to.
const WAIT: Duration = Duration::from_secs(30);
/// The frame type of an AMQP method, and the octet that ends every frame.
const METHOD_FRAME: u8 = 1;
const FRAME_END: u8 = 0xCE;

/// How the stand-in answers one step.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Step {
    Accept,
    /// Closes the connection for a login or a channel, and the channel for what a client asks on it.
    Refuse {
        code: u16,
        text: &'static str,
    },
    /// Answers nothing, and tells [`StandInBroker::left_unanswered`].
    Ignore,
}

/// How the stand-in answers the steps of one connection.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Script {
    pub(crate) login: Step,
    pub(crate) channel: Step,
    pub(crate) lookup: Step,
    pub(crate) consume: Step,
}

impl Script {
    pub(crate) const ACCEPTING: Self = Self {
        login: Step::Accept,
        channel: Step::Accept,
        lookup: Step::Accept,
        consume: Step::Accept,
    };

    pub(crate) fn login(login: Step) -> Self {
        Self {
            login,
            ..Self::ACCEPTING
        }
    }

    pub(crate) fn channel(channel: Step) -> Self {
        Self {
            channel,
            ..Self::ACCEPTING
        }
    }

    pub(crate) fn lookup(lookup: Step) -> Self {
        Self {
            lookup,
            ..Self::ACCEPTING
        }
    }

    pub(crate) fn consume(consume: Step) -> Self {
        Self {
            consume,
            ..Self::ACCEPTING
        }
    }
}

/// A broker that serves the connections a test scripts, one after another.
pub(crate) struct StandInBroker {
    address: SocketAddr,
    unanswered: Arc<Notify>,
    serving: JoinHandle<()>,
}

impl StandInBroker {
    pub(crate) async fn start(scripts: Vec<Script>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback port is available");
        let address = listener
            .local_addr()
            .assured("a bound listener has an address");
        let unanswered = Arc::new(Notify::new());
        let serving = nervix_primitives::task::spawn({
            let unanswered = unanswered.clone();
            async move {
                for script in scripts {
                    let (stream, _) = listener
                        .accept()
                        .await
                        .assured("a listening socket accepts the client under test");
                    let connection = ServedConnection {
                        stream,
                        script,
                        unanswered: unanswered.clone(),
                    };
                    connection.serve().await;
                }
            }
        });
        Self {
            address,
            unanswered,
            serving,
        }
    }

    /// The entries of a client that connects to this broker.
    pub(crate) fn client(&self) -> Vec<ClientConfigEntry> {
        vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: format!("amqp://guest:guest@{}/%2f", self.address),
        }]
    }

    /// Returns once a step was left unanswered.
    pub(crate) async fn left_unanswered(&self) {
        timeout(WAIT, self.unanswered.notified())
            .await
            .assured("the client asks for the step its test leaves unanswered");
    }

    /// Returns once the client ended every scripted connection.
    pub(crate) async fn every_connection_ended(self) {
        timeout(WAIT, self.serving)
            .await
            .assured("the client ends each of its connections")
            .assured("serving a scripted connection does not panic");
    }
}

/// What a refused step closes.
#[derive(Debug, Clone, Copy)]
enum Closes {
    Connection,
    Channel,
}

/// One connection, whose client decides when it ends.
struct ServedConnection {
    stream: TcpStream,
    script: Script,
    unanswered: Arc<Notify>,
}

impl ServedConnection {
    async fn serve(mut self) {
        let mut protocol = [0_u8; 8];
        self.stream
            .read_exact(&mut protocol)
            .await
            .assured("a client sends its protocol header first");
        self.send(
            0,
            AMQPClass::Connection(connection::AMQPMethod::Start(connection::Start {
                version_major: 0,
                version_minor: 9,
                server_properties: FieldTable::default(),
                mechanisms: "PLAIN".into(),
                locales: "en_US".into(),
            })),
        )
        .await;
        while let Some((channel, method)) = self.receive().await {
            self.answer(channel, method).await;
        }
    }

    async fn answer(&mut self, channel: u16, method: AMQPClass) {
        match method {
            AMQPClass::Connection(connection::AMQPMethod::StartOk(_)) => {
                let tune = AMQPClass::Connection(connection::AMQPMethod::Tune(connection::Tune {
                    channel_max: 16,
                    frame_max: 131_072,
                    heartbeat: 0,
                }));
                self.step(self.script.login, Closes::Connection, channel, tune)
                    .await;
            }
            AMQPClass::Connection(connection::AMQPMethod::Open(_)) => {
                let opened =
                    AMQPClass::Connection(connection::AMQPMethod::OpenOk(connection::OpenOk {}));
                self.send(channel, opened).await;
            }
            AMQPClass::Connection(connection::AMQPMethod::Close(_)) => {
                let closed =
                    AMQPClass::Connection(connection::AMQPMethod::CloseOk(connection::CloseOk {}));
                self.send(channel, closed).await;
            }
            AMQPClass::Connection(
                connection::AMQPMethod::TuneOk(_) | connection::AMQPMethod::CloseOk(_),
            )
            | AMQPClass::Channel(channel::AMQPMethod::CloseOk(_)) => {}
            AMQPClass::Channel(channel::AMQPMethod::Open(_)) => {
                let opened = AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {}));
                self.step(self.script.channel, Closes::Connection, channel, opened)
                    .await;
            }
            AMQPClass::Channel(channel::AMQPMethod::Close(_)) => {
                let closed = AMQPClass::Channel(channel::AMQPMethod::CloseOk(channel::CloseOk {}));
                self.send(channel, closed).await;
            }
            AMQPClass::Confirm(confirm::AMQPMethod::Select(_)) => {
                let selected =
                    AMQPClass::Confirm(confirm::AMQPMethod::SelectOk(confirm::SelectOk {}));
                self.send(channel, selected).await;
            }
            AMQPClass::Queue(queue::AMQPMethod::Declare(declare)) => {
                assert!(declare.passive, "a lookup creates nothing: {declare:?}");
                let declared = AMQPClass::Queue(queue::AMQPMethod::DeclareOk(queue::DeclareOk {
                    queue: declare.queue,
                    message_count: 0,
                    consumer_count: 0,
                }));
                self.step(self.script.lookup, Closes::Channel, channel, declared)
                    .await;
            }
            AMQPClass::Exchange(exchange::AMQPMethod::Declare(declare)) => {
                assert!(declare.passive, "a lookup creates nothing: {declare:?}");
                let declared =
                    AMQPClass::Exchange(exchange::AMQPMethod::DeclareOk(exchange::DeclareOk {}));
                self.step(self.script.lookup, Closes::Channel, channel, declared)
                    .await;
            }
            AMQPClass::Basic(basic::AMQPMethod::Qos(_)) => {
                let set = AMQPClass::Basic(basic::AMQPMethod::QosOk(basic::QosOk {}));
                self.send(channel, set).await;
            }
            AMQPClass::Basic(basic::AMQPMethod::Consume(consume)) => {
                let started = AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                    consumer_tag: consume.consumer_tag,
                }));
                self.step(self.script.consume, Closes::Channel, channel, started)
                    .await;
            }
            other => panic!("the stand-in broker answers no {other:?}"),
        }
    }

    /// Answers one step the client asked on `channel` as its script says: with `accepted` where the
    /// script accepts it, and by closing what `closes` names where the script refuses it.
    async fn step(&mut self, step: Step, closes: Closes, channel: u16, accepted: AMQPClass) {
        let (code, text) = match step {
            Step::Accept => {
                self.send(channel, accepted).await;
                return;
            }
            Step::Ignore => {
                self.unanswered.notify_one();
                return;
            }
            Step::Refuse { code, text } => (code, ShortString::from(text)),
        };
        match closes {
            Closes::Connection => {
                let close = connection::Close {
                    reply_code: code,
                    reply_text: text,
                    class_id: 0,
                    method_id: 0,
                };
                self.send(
                    0,
                    AMQPClass::Connection(connection::AMQPMethod::Close(close)),
                )
                .await;
            }
            Closes::Channel => {
                let close = channel::Close {
                    reply_code: code,
                    reply_text: text,
                    class_id: 0,
                    method_id: 0,
                };
                self.send(
                    channel,
                    AMQPClass::Channel(channel::AMQPMethod::Close(close)),
                )
                .await;
            }
        }
    }

    async fn send(&mut self, channel: u16, method: AMQPClass) {
        let payload = gen_class(&method)(Vec::new().into())
            .assured("the codec writes every method the stand-in answers with")
            .write;
        let length = u32::try_from(payload.len()).assured("a scripted method is small");
        let mut frame = vec![METHOD_FRAME];
        frame.extend_from_slice(&channel.to_be_bytes());
        frame.extend_from_slice(&length.to_be_bytes());
        frame.extend_from_slice(&payload);
        frame.push(FRAME_END);
        self.stream
            .write_all(&frame)
            .await
            .assured("the client is connected while it waits for its answer");
    }

    /// The next method the client sent and the channel it sent it on, and nothing once the client
    /// ended the connection.
    async fn receive(&mut self) -> Option<(u16, AMQPClass)> {
        let mut header = [0_u8; 7];
        // A connection the client ended has no further frame, however it ended.
        self.stream.read_exact(&mut header).await.ok()?;
        let [frame, channel_high, channel_low, length @ ..] = header;
        assert_eq!(frame, METHOD_FRAME, "the client sends only methods here");
        let length = usize::try_from(u32::from_be_bytes(length)).assured("a u32 fits a usize");
        let mut payload = vec![0_u8; length];
        self.stream.read_exact(&mut payload).await.ok()?;
        let mut end = [0_u8; 1];
        self.stream.read_exact(&mut end).await.ok()?;
        assert_eq!(end, [FRAME_END]);
        let (rest, method) =
            parse_class(payload.as_slice()).assured("the client sends methods AMQP defines");
        assert!(rest.is_empty(), "{rest:?} follows the method");
        Some((u16::from_be_bytes([channel_high, channel_low]), method))
    }
}

/// A resolver for literal addresses only: they need no query, so its name server is never asked.
pub(crate) struct LiteralAddressResolver {
    pub(crate) dns: DnsResolver,
    _files: TempDir,
}

impl LiteralAddressResolver {
    pub(crate) async fn load() -> Self {
        let files = tempfile::tempdir().assured("a temporary directory can be created");
        let resolver_configuration = files.path().join("resolv.conf");
        let hosts_file = files.path().join("hosts");
        std::fs::write(&resolver_configuration, "options timeout:1 attempts:1\n")
            .assured("the resolver configuration can be written");
        std::fs::write(&hosts_file, "").assured("the hosts file can be written");
        let dns = DnsResolver::load(
            DnsConfiguration {
                resolver_configuration,
                hosts_file,
                name_servers: NameServers::Explicit(vec![SocketAddr::from(([127, 0, 0, 1], 53))]),
            },
            DnsSettings::default(),
        )
        .await
        .assured("the fixture configuration is valid");
        Self { dns, _files: files }
    }
}
