//! A stand-in for a RabbitMQ broker that answers each step of a connection as a test scripts it.
//!
//! Layer: test harness.
//! - **Owns.** The AMQP frames of a login, a channel, a passive lookup, a consumer, a publish and a
//!   `basic.qos`, which of them a script refuses, leaves unanswered or ends the connection on, what
//!   it does with each message a client publishes as a broker's `max_message_size` and bindings
//!   would, the deliveries it sends a consumer, and observing what it took, how the client settled
//!   each delivery and that the client ended its connection.
//! - **Depends on.** Lapin's AMQP method codec, loopback sockets and the node resolver's literal
//!   addresses.
//! - **Must not know.** What an answer means to an entity or to the host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "scripts a broker for the crate's owner checks")
)]

use std::{collections::BTreeSet, net::SocketAddr, time::Duration};

use lapin::{
    protocol::{
        AMQPClass, basic, channel, confirm, connection, exchange, gen_class, parse_class, queue,
    },
    types::{FieldTable, ShortString},
};
use meticulous::{OptionExt as _, ResultExt as _};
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
/// The frame types of an AMQP method, a content header and a part of a content body, and the octet
/// that ends every frame.
const METHOD_FRAME: u8 = 1;
const HEADER_FRAME: u8 = 2;
const BODY_FRAME: u8 = 3;
const FRAME_END: u8 = 0xCE;
/// The largest frame the stand-in tunes a connection to, and what a body frame's envelope takes of
/// it: its type, its channel, its size and the octet that ends it.
const FRAME_MAX: u32 = 131_072;
const BODY_FRAME_ENVELOPE: usize = 8;
/// Where a content header holds the size of its body: after its class and its weight, two octets
/// each, as eight octets.
const BODY_SIZE_AT: std::ops::Range<usize> = 4..12;
/// What the stand-in answers a mandatory message no binding routes with, as RabbitMQ does.
const NO_ROUTE: u16 = 312;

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
    /// Ends the connection without a close, as a lost network does.
    HangUp,
}

/// How the stand-in answers the steps of one connection.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Script {
    pub(crate) login: Step,
    pub(crate) channel: Step,
    pub(crate) lookup: Step,
    pub(crate) consume: Step,
    /// A `basic.qos`: an ingestor's prefetch window, or the round trip that ends an emitter's
    /// `NO ACK` write.
    pub(crate) qos: Step,
    /// The largest body the stand-in takes, as a broker's `max_message_size`. A larger one closes
    /// the channel it arrived on with the broker's refusal, and the stand-in takes nothing written
    /// on that channel after it.
    pub(crate) max_message_size: Option<usize>,
    /// The one routing key no binding routes: a mandatory message published under it is returned
    /// unrouted with `NO_ROUTE`, and every other message is taken.
    pub(crate) unrouted_key: Option<&'static str>,
    /// The bodies the stand-in delivers to a consumer once it started it, in order, under the
    /// delivery tags 1, 2 and on, from the default exchange and under the consumer's queue.
    pub(crate) deliveries: &'static [&'static [u8]],
    /// Whether the stand-in ends the connection without a close once it delivered them, as a lost
    /// network does.
    pub(crate) hang_up_after_deliveries: bool,
    /// How the stand-in answers `Basic.Cancel`.
    pub(crate) cancel: Step,
    /// The bodies the stand-in delivers when a client opens a second or later consumer on the same
    /// connection, continuing the channel's delivery tags.
    pub(crate) reopen_deliveries: &'static [&'static [u8]],
    /// When set, the stand-in ends the connection without a close once it has received this many
    /// `Basic.Nack` frames, simulating a broker outage during a pause.
    pub(crate) hang_up_after_nacks: Option<usize>,
    /// How the stand-in answers `Connection.Close`.
    pub(crate) close: Step,
    /// Whether the stand-in waits for [`StandInBroker::release_close_ok`] before answering
    /// `Connection.Close` with `Connection.Close-Ok`.
    pub(crate) hold_close_ok: bool,
}

impl Script {
    pub(crate) const ACCEPTING: Self = Self {
        login: Step::Accept,
        channel: Step::Accept,
        lookup: Step::Accept,
        consume: Step::Accept,
        qos: Step::Accept,
        max_message_size: None,
        unrouted_key: None,
        deliveries: &[],
        hang_up_after_deliveries: false,
        cancel: Step::Accept,
        reopen_deliveries: &[],
        hang_up_after_nacks: None,
        close: Step::Accept,
        hold_close_ok: false,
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

    pub(crate) fn qos(qos: Step) -> Self {
        Self {
            qos,
            ..Self::ACCEPTING
        }
    }
}

/// Ordered AMQP consumer/settlement methods observed by the stand-in broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServedEvent {
    Consume,
    Cancel,
    Ack { delivery_tag: u64 },
    Nack { delivery_tag: u64, requeue: bool },
}

/// What a stand-in broker served its client, over every connection it scripted.
#[derive(Debug, Default)]
pub(crate) struct Served {
    /// The bodies of the messages it took, in the order it took them. A message it returned or
    /// refused, and one written on a channel after a refusal, is not taken.
    pub(crate) took: Vec<Vec<u8>>,
    /// How many times the client asked for a `basic.qos`.
    pub(crate) qos_requests: usize,
    /// How many times the client started a consumer via `basic.consume`.
    pub(crate) consume_requests: usize,
    /// The consumer tags the client cancelled via `basic.cancel`, in order.
    pub(crate) cancel_requests: Vec<ShortString>,
    /// The acknowledgements the client wrote for its deliveries, in the order it wrote them.
    pub(crate) acknowledged: Vec<basic::Ack>,
    /// The negative acknowledgements the client wrote for its deliveries, in the order it wrote
    /// them.
    pub(crate) rejected: Vec<basic::Nack>,
    /// The `basic.reject`s the client wrote for its deliveries, in the order it wrote them.
    pub(crate) refused: Vec<basic::Reject>,
    /// How many times the client asked for `Connection.Close`.
    pub(crate) close_requests: usize,
    /// Ordered consumer lifecycle and settlement methods received from the client.
    pub(crate) events: Vec<ServedEvent>,
}

impl Served {
    fn add(&mut self, connection: Self) {
        self.took.extend(connection.took);
        self.cancel_requests.extend(connection.cancel_requests);
        self.acknowledged.extend(connection.acknowledged);
        self.rejected.extend(connection.rejected);
        self.refused.extend(connection.refused);
        self.events.extend(connection.events);
        self.qos_requests = self
            .qos_requests
            .checked_add(connection.qos_requests)
            .assured("a check asks for far fewer than usize::MAX round trips");
        self.consume_requests = self
            .consume_requests
            .checked_add(connection.consume_requests)
            .assured("a check asks for far fewer than usize::MAX consume requests");
        self.close_requests = self
            .close_requests
            .checked_add(connection.close_requests)
            .assured("a check asks for far fewer than usize::MAX connection closes");
    }
}

/// A broker that serves the connections a test scripts, one after another.
pub(crate) struct StandInBroker {
    address: SocketAddr,
    unanswered: Arc<Notify>,
    close_received: Arc<Notify>,
    release_close_ok: Arc<Notify>,
    serving: JoinHandle<Served>,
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
        let close_received = Arc::new(Notify::new());
        let release_close_ok = Arc::new(Notify::new());
        let serving = nervix_primitives::task::spawn({
            let unanswered = unanswered.clone();
            let close_received = close_received.clone();
            let release_close_ok = release_close_ok.clone();
            async move {
                let mut served = Served::default();
                for script in scripts {
                    let (stream, _) = listener
                        .accept()
                        .await
                        .assured("a listening socket accepts the client under test");
                    let connection = ServedConnection {
                        stream,
                        script,
                        unanswered: unanswered.clone(),
                        close_received: close_received.clone(),
                        release_close_ok: release_close_ok.clone(),
                        closing: BTreeSet::new(),
                        next_delivery_tag: 0,
                        publication: None,
                        served: Served::default(),
                    };
                    served.add(connection.serve().await);
                }
                served
            }
        });
        Self {
            address,
            unanswered,
            close_received,
            release_close_ok,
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

    /// Returns once the client sent `Connection.Close`.
    pub(crate) async fn wait_for_close_request(&self) {
        timeout(WAIT, self.close_received.notified())
            .await
            .assured("the client sends Connection.Close");
    }

    /// Allows a held `Connection.Close` to receive `Connection.Close-Ok`.
    pub(crate) fn release_close_ok(&self) {
        self.release_close_ok.notify_one();
    }

    /// What the stand-in served, once the client ended every scripted connection.
    pub(crate) async fn every_connection_ended(self) -> Served {
        timeout(WAIT, self.serving)
            .await
            .assured("the client ends each of its connections")
            .assured("serving a scripted connection does not panic")
    }
}

/// What a refused step closes.
#[derive(Debug, Clone, Copy)]
enum Closes {
    Connection,
    Channel,
}

/// Whether the stand-in keeps serving a connection after a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Serving {
    Continues,
    /// The stand-in ended the connection, as its script says.
    HungUp,
}

/// One frame a client sent, by its type.
enum Frame {
    Method(AMQPClass),
    /// A content header, exactly as the client wrote it.
    Header(Vec<u8>),
    /// A part of a content body.
    Body(Vec<u8>),
}

/// A message the client is publishing whose content has not all arrived yet.
struct Publication {
    channel: u16,
    publish: basic::Publish,
    /// The content header as the client wrote it, which a return sends back unchanged, and the size
    /// of the body it announces.
    header: Option<ContentHeader>,
    body: Vec<u8>,
}

struct ContentHeader {
    written: Vec<u8>,
    body_size: usize,
}

/// One connection, whose client decides when it ends.
struct ServedConnection {
    stream: TcpStream,
    script: Script,
    unanswered: Arc<Notify>,
    close_received: Arc<Notify>,
    release_close_ok: Arc<Notify>,
    /// The channels the stand-in closed whose client has not confirmed the close yet: a broker
    /// discards what a client writes on them meanwhile.
    closing: BTreeSet<u16>,
    /// Last delivery tag emitted on this connection, continuing across reopened consumers.
    next_delivery_tag: u64,
    publication: Option<Publication>,
    served: Served,
}

impl ServedConnection {
    async fn serve(mut self) -> Served {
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
        while let Some((channel, frame)) = self.receive().await {
            if self.closing.contains(&channel) {
                if let Frame::Method(AMQPClass::Channel(channel::AMQPMethod::CloseOk(_))) = frame {
                    self.closing.remove(&channel);
                }
                continue;
            }
            let serving = match frame {
                Frame::Method(method) => self.answer(channel, method).await,
                Frame::Header(written) => self.content_header(channel, written).await,
                Frame::Body(part) => self.content_body(channel, part).await,
            };
            if serving == Serving::HungUp {
                break;
            }
        }
        self.served
    }

    async fn answer(&mut self, channel: u16, method: AMQPClass) -> Serving {
        match method {
            AMQPClass::Connection(connection::AMQPMethod::StartOk(_)) => {
                let tune = AMQPClass::Connection(connection::AMQPMethod::Tune(connection::Tune {
                    channel_max: 16,
                    frame_max: FRAME_MAX,
                    heartbeat: 0,
                }));
                self.step(self.script.login, Closes::Connection, channel, tune)
                    .await
            }
            AMQPClass::Connection(connection::AMQPMethod::Open(_)) => {
                let opened =
                    AMQPClass::Connection(connection::AMQPMethod::OpenOk(connection::OpenOk {}));
                self.send(channel, opened).await;
                Serving::Continues
            }
            AMQPClass::Connection(connection::AMQPMethod::Close(_)) => {
                self.served.close_requests = self
                    .served
                    .close_requests
                    .checked_add(1)
                    .assured("a check asks for far fewer than usize::MAX connection closes");
                self.close_received.notify_one();
                if self.script.hold_close_ok {
                    timeout(WAIT, self.release_close_ok.notified())
                        .await
                        .assured("the test releases the held Connection.Close-Ok");
                }
                let closed =
                    AMQPClass::Connection(connection::AMQPMethod::CloseOk(connection::CloseOk {}));
                self.step(self.script.close, Closes::Connection, channel, closed)
                    .await
            }
            AMQPClass::Connection(
                connection::AMQPMethod::TuneOk(_) | connection::AMQPMethod::CloseOk(_),
            )
            | AMQPClass::Channel(channel::AMQPMethod::CloseOk(_)) => Serving::Continues,
            AMQPClass::Channel(channel::AMQPMethod::Open(_)) => {
                let opened = AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {}));
                self.step(self.script.channel, Closes::Connection, channel, opened)
                    .await
            }
            AMQPClass::Channel(channel::AMQPMethod::Close(_)) => {
                let closed = AMQPClass::Channel(channel::AMQPMethod::CloseOk(channel::CloseOk {}));
                self.send(channel, closed).await;
                Serving::Continues
            }
            AMQPClass::Confirm(confirm::AMQPMethod::Select(_)) => {
                let selected =
                    AMQPClass::Confirm(confirm::AMQPMethod::SelectOk(confirm::SelectOk {}));
                self.send(channel, selected).await;
                Serving::Continues
            }
            AMQPClass::Queue(queue::AMQPMethod::Declare(declare)) => {
                assert!(declare.passive, "a lookup creates nothing: {declare:?}");
                let declared = AMQPClass::Queue(queue::AMQPMethod::DeclareOk(queue::DeclareOk {
                    queue: declare.queue,
                    message_count: 0,
                    consumer_count: 0,
                }));
                self.step(self.script.lookup, Closes::Channel, channel, declared)
                    .await
            }
            AMQPClass::Exchange(exchange::AMQPMethod::Declare(declare)) => {
                assert!(declare.passive, "a lookup creates nothing: {declare:?}");
                let declared =
                    AMQPClass::Exchange(exchange::AMQPMethod::DeclareOk(exchange::DeclareOk {}));
                self.step(self.script.lookup, Closes::Channel, channel, declared)
                    .await
            }
            AMQPClass::Basic(basic::AMQPMethod::Qos(_)) => {
                self.served.qos_requests = self
                    .served
                    .qos_requests
                    .checked_add(1)
                    .assured("a check asks for far fewer than usize::MAX round trips");
                let set = AMQPClass::Basic(basic::AMQPMethod::QosOk(basic::QosOk {}));
                self.step(self.script.qos, Closes::Channel, channel, set)
                    .await
            }
            AMQPClass::Basic(basic::AMQPMethod::Consume(consume)) => {
                let first_consume = self.served.consume_requests == 0;
                self.served.consume_requests = self
                    .served
                    .consume_requests
                    .checked_add(1)
                    .assured("a check asks for far fewer than usize::MAX consume requests");
                self.served.events.push(ServedEvent::Consume);
                let started = AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                    consumer_tag: consume.consumer_tag.clone(),
                }));
                let consuming = matches!(self.script.consume, Step::Accept);
                let serving = self
                    .step(self.script.consume, Closes::Channel, channel, started)
                    .await;
                if consuming {
                    let bodies = if first_consume {
                        self.script.deliveries
                    } else {
                        self.script.reopen_deliveries
                    };
                    self.deliver(channel, &consume, bodies).await;
                    if first_consume && self.script.hang_up_after_deliveries {
                        return Serving::HungUp;
                    }
                }
                serving
            }
            AMQPClass::Basic(basic::AMQPMethod::Cancel(cancel)) => {
                self.served
                    .cancel_requests
                    .push(cancel.consumer_tag.clone());
                self.served.events.push(ServedEvent::Cancel);
                if cancel.nowait {
                    return Serving::Continues;
                }
                let cancelled = AMQPClass::Basic(basic::AMQPMethod::CancelOk(basic::CancelOk {
                    consumer_tag: cancel.consumer_tag,
                }));
                self.step(self.script.cancel, Closes::Channel, channel, cancelled)
                    .await
            }
            AMQPClass::Basic(basic::AMQPMethod::Ack(acknowledged)) => {
                self.served.events.push(ServedEvent::Ack {
                    delivery_tag: acknowledged.delivery_tag,
                });
                self.served.acknowledged.push(acknowledged);
                Serving::Continues
            }
            AMQPClass::Basic(basic::AMQPMethod::Nack(rejected)) => {
                self.served.events.push(ServedEvent::Nack {
                    delivery_tag: rejected.delivery_tag,
                    requeue: rejected.requeue,
                });
                self.served.rejected.push(rejected);
                if self
                    .script
                    .hang_up_after_nacks
                    .is_some_and(|limit| self.served.rejected.len() >= limit)
                {
                    return Serving::HungUp;
                }
                Serving::Continues
            }
            AMQPClass::Basic(basic::AMQPMethod::Reject(refused)) => {
                self.served.refused.push(refused);
                Serving::Continues
            }
            AMQPClass::Basic(basic::AMQPMethod::Publish(publish)) => {
                assert!(
                    self.publication.is_none(),
                    "a client writes one message's content before its next publish"
                );
                self.publication = Some(Publication {
                    channel,
                    publish,
                    header: None,
                    body: Vec::new(),
                });
                Serving::Continues
            }
            other => panic!("the stand-in broker answers no {other:?}"),
        }
    }

    /// Answers one step the client asked on `channel` as its script says: with `accepted` where the
    /// script accepts it, and by closing what `closes` names where the script refuses it.
    async fn step(
        &mut self,
        step: Step,
        closes: Closes,
        channel: u16,
        accepted: AMQPClass,
    ) -> Serving {
        let (code, text) = match step {
            Step::Accept => {
                self.send(channel, accepted).await;
                return Serving::Continues;
            }
            Step::Ignore => {
                self.unanswered.notify_one();
                return Serving::Continues;
            }
            Step::HangUp => return Serving::HungUp,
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
            Closes::Channel => self.close_channel(channel, code, text).await,
        }
        Serving::Continues
    }

    /// Closes `channel` with `code` and `text`, discarding what the client writes on it until it
    /// confirms the close.
    async fn close_channel(&mut self, channel: u16, code: u16, text: ShortString) {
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
        self.closing.insert(channel);
    }

    /// Delivers `bodies` to the consumer `consume` started on `channel`, each with a content header
    /// that carries no property.
    async fn deliver(&mut self, channel: u16, consume: &basic::Consume, bodies: &[&[u8]]) {
        for body in bodies {
            self.next_delivery_tag = self
                .next_delivery_tag
                .checked_add(1)
                .assured("a check delivers far fewer than u64::MAX messages");
            let delivered = basic::Deliver {
                consumer_tag: consume.consumer_tag.clone(),
                delivery_tag: self.next_delivery_tag,
                redelivered: false,
                exchange: "".into(),
                routing_key: consume.queue.clone(),
            };
            self.send(
                channel,
                AMQPClass::Basic(basic::AMQPMethod::Deliver(delivered)),
            )
            .await;
            let body_size = u64::try_from(body.len()).assured("a usize fits a u64");
            // A content header: its class, its weight, its body's size and no property flag.
            let mut header = Vec::new();
            header.extend_from_slice(&basic::CLASS_ID.to_be_bytes());
            header.extend_from_slice(&0_u16.to_be_bytes());
            header.extend_from_slice(&body_size.to_be_bytes());
            header.extend_from_slice(&0_u16.to_be_bytes());
            self.send_frame(HEADER_FRAME, channel, &header).await;
            if !body.is_empty() {
                self.send_frame(BODY_FRAME, channel, body).await;
            }
        }
    }

    /// The content header of the message the client is publishing on `channel`.
    async fn content_header(&mut self, channel: u16, written: Vec<u8>) -> Serving {
        let publication = self
            .publication
            .as_mut()
            .assured("a content header follows the publish it belongs to");
        assert_eq!(
            publication.channel, channel,
            "a content follows its publish"
        );
        let body_size = written
            .get(BODY_SIZE_AT)
            .assured("a content header holds its body's size");
        let body_size = u64::from_be_bytes(
            body_size
                .try_into()
                .assured("the body's size is eight octets"),
        );
        let body_size = usize::try_from(body_size).assured("a check publishes small bodies");
        publication.header = Some(ContentHeader { written, body_size });
        if body_size == 0 {
            self.published().await;
        }
        Serving::Continues
    }

    /// A part of the body of the message the client is publishing on `channel`.
    async fn content_body(&mut self, channel: u16, part: Vec<u8>) -> Serving {
        let publication = self
            .publication
            .as_mut()
            .assured("a content body follows the publish it belongs to");
        assert_eq!(
            publication.channel, channel,
            "a content follows its publish"
        );
        let header = publication
            .header
            .as_ref()
            .assured("a content body follows its header");
        let body_size = header.body_size;
        publication.body.extend_from_slice(&part);
        assert!(
            publication.body.len() <= body_size,
            "a body is no longer than its header says"
        );
        if publication.body.len() == body_size {
            self.published().await;
        }
        Serving::Continues
    }

    /// Takes, returns or refuses the message the client just finished publishing, as a broker with
    /// the script's `max_message_size` and bindings does.
    async fn published(&mut self) {
        let Publication {
            channel,
            publish,
            header,
            body,
        } = self
            .publication
            .take()
            .assured("a message is published once its content arrived");
        let header = header.assured("a published message's header arrived");
        if let Some(limit) = self.script.max_message_size
            && body.len() > limit
        {
            let refusal = format!(
                "PRECONDITION_FAILED - message size {} is larger than configured max size {limit}",
                body.len()
            );
            self.close_channel(channel, 406, ShortString::from(refusal))
                .await;
            return;
        }
        let unrouted = Some(publish.routing_key.as_str()) == self.script.unrouted_key;
        if publish.mandatory && unrouted {
            let returned = basic::Return {
                reply_code: NO_ROUTE,
                reply_text: "NO_ROUTE".into(),
                exchange: publish.exchange,
                routing_key: publish.routing_key,
            };
            self.send(
                channel,
                AMQPClass::Basic(basic::AMQPMethod::Return(returned)),
            )
            .await;
            self.send_frame(HEADER_FRAME, channel, &header.written)
                .await;
            let part_size = usize::try_from(FRAME_MAX)
                .assured("a u32 fits a usize")
                .checked_sub(BODY_FRAME_ENVELOPE)
                .assured("a frame holds more than its envelope");
            for part in body.chunks(part_size) {
                self.send_frame(BODY_FRAME, channel, part).await;
            }
            return;
        }
        self.served.took.push(body);
    }

    async fn send(&mut self, channel: u16, method: AMQPClass) {
        let payload = gen_class(&method)(Vec::new().into())
            .assured("the codec writes every method the stand-in answers with")
            .write;
        self.send_frame(METHOD_FRAME, channel, &payload).await;
    }

    async fn send_frame(&mut self, kind: u8, channel: u16, payload: &[u8]) {
        let length = u32::try_from(payload.len()).assured("a scripted frame is small");
        let mut frame = vec![kind];
        frame.extend_from_slice(&channel.to_be_bytes());
        frame.extend_from_slice(&length.to_be_bytes());
        frame.extend_from_slice(payload);
        frame.push(FRAME_END);
        self.stream
            .write_all(&frame)
            .await
            .assured("the client is connected while it waits for its answer");
    }

    /// The next frame the client sent and the channel it sent it on, and nothing once the client
    /// ended the connection.
    async fn receive(&mut self) -> Option<(u16, Frame)> {
        let mut header = [0_u8; 7];
        // A connection the client ended has no further frame, however it ended.
        self.stream.read_exact(&mut header).await.ok()?;
        let [kind, channel_high, channel_low, length @ ..] = header;
        let length = usize::try_from(u32::from_be_bytes(length)).assured("a u32 fits a usize");
        let mut payload = vec![0_u8; length];
        self.stream.read_exact(&mut payload).await.ok()?;
        let mut end = [0_u8; 1];
        self.stream.read_exact(&mut end).await.ok()?;
        assert_eq!(end, [FRAME_END]);
        let frame = match kind {
            METHOD_FRAME => {
                let (rest, method) = parse_class(payload.as_slice())
                    .assured("the client sends methods AMQP defines");
                assert!(rest.is_empty(), "{rest:?} follows the method");
                Frame::Method(method)
            }
            HEADER_FRAME => Frame::Header(payload),
            BODY_FRAME => Frame::Body(payload),
            other => panic!("the client sends no frame of type {other} here"),
        };
        Some((u16::from_be_bytes([channel_high, channel_low]), frame))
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
