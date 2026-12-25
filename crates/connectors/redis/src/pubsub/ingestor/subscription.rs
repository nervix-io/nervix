//! One bounded Redis subscription and its exact transport lifetime.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Protocol setup, the channel or pattern subscription and Redis's confirmation of it,
//!   reading one reply at a time and only while its ingestor asks for a message, through the
//!   driver's reader that holds at most `max_message_size` bytes of a reply, the messages it
//!   parses, and idle probes on the same socket.
//! - **Depends on.** An open stream to the server, Redis's command encoder and bounded reply
//!   reader, the vocabulary's subscription target, validated deadlines, the operation budget an
//!   idle interval is spent from, `error-stack`, Tokio's I/O traits, and the primitives boundary's
//!   timers.
//! - **Must not know.** How its stream was resolved, dialled or secured, runtime hosts, graph
//!   state, quiesce policy, branches or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the Redis subscription engine")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "receives validated subscription settings")
)]

use std::{fmt, io, num::NonZeroUsize};

use error_stack::{Report, ResultExt as _};
use nervix_connector::ConfiguredDeadline;
use nervix_dns::{LookupShare, OperationBudget};
use nervix_models::RedisSubscriptionTarget;
use nervix_primitives::time::sleep;
use redis::{
    BoundedReply, BoundedReplyReader, Cmd, ProtocolVersion, PushKind, RedisConnectionInfo, Value,
};
use tokio::io::{AsyncWriteExt as _, ReadHalf, WriteHalf};

use super::{RedisPubSubIngestorError, RedisPubSubIngestorResult};
use crate::{
    connection::RedisStream,
    pubsub::session::{self, LoginUser},
};

/// One subscription: its socket, the reader of its replies and its idle probe.
///
/// Nothing reads the socket while the ingestor is not asking for a message, so Redis keeps what is
/// published in the meantime. Every read keeps its progress in the subscription, so a read the
/// host cancels loses nothing.
pub(super) struct RedisSubscription {
    input: ReadHalf<RedisStream>,
    output: WriteHalf<RedisStream>,
    replies: BoundedReplyReader,
    idle_timeout: ConfiguredDeadline,
    probe: Probe,
}

impl fmt::Debug for RedisSubscription {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RedisSubscription")
            .finish_non_exhaustive()
    }
}

/// What one read of a subscription returns.
#[derive(Debug)]
pub(super) enum Delivery {
    /// A message published to the subscription.
    Message(DeliveredMessage),
    /// A message longer than the client's `max_message_size`. The reader discarded it as it
    /// arrived, without holding it whole.
    Oversized,
}

impl RedisSubscription {
    /// Sets the connection up, subscribes, and waits for Redis to confirm the subscription.
    pub(super) async fn open(
        stream: RedisStream,
        settings: &RedisConnectionInfo,
        subscription: &RedisSubscriptionTarget,
        max_message_size: NonZeroUsize,
        idle_timeout: ConfiguredDeadline,
    ) -> RedisPubSubIngestorResult<Self> {
        let (input, output) = tokio::io::split(stream);
        let mut opened = Self {
            input,
            output,
            replies: BoundedReplyReader::new(max_message_size),
            idle_timeout,
            probe: Probe::default(),
        };
        opened.setup(settings).await?;
        opened.subscribe(subscription).await?;
        Ok(opened)
    }

    /// Reads the subscription's next delivery, reading past the answers to its idle probes.
    ///
    /// Cancel safe: a read the host cancels leaves its progress in the subscription, and the next
    /// read continues it.
    pub(super) async fn next_delivery(&mut self) -> RedisPubSubIngestorResult<Delivery> {
        loop {
            let value = match self.next_reply().await? {
                BoundedReply::Value(value) => value,
                BoundedReply::Oversized { .. } => return Ok(Delivery::Oversized),
                _ => return Err(Self::unexpected_reply()),
            };
            let value = value
                .extract_error()
                .change_context(RedisPubSubIngestorError::SubscriptionRead)?;
            if is_pong(&value) {
                continue;
            }
            let Some(message) = DeliveredMessage::from_value(value) else {
                return Err(Self::unexpected_reply());
            };
            return Ok(Delivery::Message(message));
        }
    }

    fn unexpected_reply() -> Report<RedisPubSubIngestorError> {
        Report::new(RedisPubSubIngestorError::UnexpectedResponse {
            operation: "receiving a subscription message",
        })
    }

    async fn setup(&mut self, settings: &RedisConnectionInfo) -> RedisPubSubIngestorResult<()> {
        if let Some(login) = session::login(settings, LoginUser::Configured) {
            if settings.protocol() == ProtocolVersion::RESP3 {
                let response = self.command(&login, "HELLO").await?;
                if !matches!(response, Value::Map(_)) {
                    return Err(Report::new(RedisPubSubIngestorError::UnexpectedResponse {
                        operation: "HELLO",
                    }));
                }
            } else {
                let response = self.command(&login, "AUTH").await?;
                expect_ok(response, "AUTH")?;
            }
        }
        if let Some(select) = session::database(settings) {
            let response = self.command(&select, "SELECT").await?;
            expect_ok(response, "SELECT")?;
        }
        Ok(())
    }

    /// Sends `command`, the `operation` of the subscription's setup, and reads Redis's answer.
    async fn command(
        &mut self,
        command: &Cmd,
        operation: &'static str,
    ) -> RedisPubSubIngestorResult<Value> {
        self.output
            .write_all(&command.get_packed_command())
            .await
            .change_context(RedisPubSubIngestorError::SubscriptionSetup)?;
        let reply = self
            .replies
            .read_reply(&mut self.input)
            .await
            .change_context(RedisPubSubIngestorError::SubscriptionSetup)?;
        let BoundedReply::Value(response) = reply else {
            return Err(Report::new(RedisPubSubIngestorError::OversizedReply {
                operation,
                max_message_size: self.replies.max_reply_size(),
            }));
        };
        response
            .extract_error()
            .change_context(RedisPubSubIngestorError::SubscriptionSetup)
    }

    async fn subscribe(
        &mut self,
        subscription: &RedisSubscriptionTarget,
    ) -> RedisPubSubIngestorResult<()> {
        let request = SubscriptionRequest::of(subscription);
        let mut command = redis::cmd(request.command());
        command.arg(subscription.as_str());
        let response = self.command(&command, request.command()).await?;
        if !request.confirmed_by(&response, subscription.as_str()) {
            return Err(Report::new(RedisPubSubIngestorError::UnexpectedResponse {
                operation: request.command(),
            }));
        }
        Ok(())
    }

    /// Reads the next reply. Once the connection has been quiet for half of `idle_timeout_ms`, it
    /// sends a `PING` on the same socket, and once it has been quiet for all of it, the read
    /// fails. Any reply proves the connection live.
    async fn next_reply(&mut self) -> RedisPubSubIngestorResult<BoundedReply> {
        let idle = self.idle_timeout;
        let quiet = nervix_primitives::expect_lint!(
            nervix::hidden_tunable,
            "the probe follows half the idle bound until its repair task declares it on the \
             client https://app.clickup.com/t/86bd8j4cy",
            idle.bound() / 2
        );
        let budget = OperationBudget::start(idle.bound(), LookupShare::Whole);
        let elapsed = || {
            Report::new(idle.elapsed("waiting for subscription activity"))
                .change_context(RedisPubSubIngestorError::IdleProbe)
        };
        let mut quiet_for = std::pin::pin!(nervix_primitives::declare_timer!(
            silence,
            "Sends PING once the connection has been quiet for half the idle bound",
            sleep(quiet)
        ));
        let mut probed = false;
        loop {
            let Self {
                input,
                output,
                replies,
                probe,
                ..
            } = self;
            nervix_primitives::select! {
                biased;
                reply = replies.read_reply(input) => {
                    return reply.change_context(RedisPubSubIngestorError::SubscriptionRead);
                }
                // A probe an earlier, cancelled read started is finished before anything else is
                // written.
                written = probe.advance(output), if probe.pending() => {
                    written.change_context(RedisPubSubIngestorError::IdleProbe)?;
                }
                () = &mut quiet_for, if !probed => {
                    if budget.remaining().is_zero() {
                        return Err(elapsed());
                    }
                    probed = true;
                    probe.start();
                }
                () = nervix_primitives::declare_timer!(
                    deadline,
                    "Fails the idle read once the whole idle bound has passed without a reply",
                    sleep(budget.remaining())
                ), if probed => return Err(elapsed()),
            }
        }
    }
}

/// Whether `response` is Redis's `+OK`.
fn expect_ok(response: Value, operation: &'static str) -> RedisPubSubIngestorResult<()> {
    match response {
        Value::Okay => Ok(()),
        Value::SimpleString(value) if value == "OK" => Ok(()),
        _ => Err(Report::new(RedisPubSubIngestorError::UnexpectedResponse {
            operation,
        })),
    }
}

/// Whether `value` answers an idle probe: `+PONG`, or a subscribed RESP2 connection's
/// `pong` array.
fn is_pong(value: &Value) -> bool {
    match value {
        Value::SimpleString(value) => value == "PONG",
        Value::Array(parts) => matches!(parts.as_slice(),
            [Value::BulkString(kind), Value::BulkString(payload)]
            if kind == b"pong" && payload.is_empty()),
        _ => false,
    }
}

/// The idle probe: a `PING` on the subscription's own socket, written one step at a time, so a
/// read the host cancels never leaves part of it on the wire with the rest forgotten.
#[derive(Debug, Default)]
struct Probe {
    /// The bytes of the probe's `PING` not yet written.
    unwritten: Vec<u8>,
    /// Whether written bytes may still wait in the stream's buffers.
    unflushed: bool,
}

impl Probe {
    /// Whether part of a probe is still to be written or flushed.
    fn pending(&self) -> bool {
        !self.unwritten.is_empty() || self.unflushed
    }

    /// Starts a probe, unless one is still being written.
    fn start(&mut self) {
        if !self.pending() {
            self.unwritten = redis::cmd("PING").get_packed_command();
        }
    }

    /// Writes or flushes the next part of the probe. Cancel safe: a write that does not complete
    /// writes nothing, so what is unwritten stays exact.
    async fn advance(&mut self, output: &mut WriteHalf<RedisStream>) -> io::Result<()> {
        if self.unwritten.is_empty() {
            output.flush().await?;
            self.unflushed = false;
            return Ok(());
        }
        let written = output.write(&self.unwritten).await?;
        if written == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.unwritten.drain(..written);
        self.unflushed = true;
        Ok(())
    }
}

/// How Redis is asked for one subscription, and how it confirms it.
#[derive(Clone, Copy)]
enum SubscriptionRequest {
    /// `SUBSCRIBE` to one channel, confirmed by a `subscribe` reply.
    Channel,
    /// `PSUBSCRIBE` to one pattern, confirmed by a `psubscribe` reply.
    Pattern,
}

impl SubscriptionRequest {
    fn of(subscription: &RedisSubscriptionTarget) -> Self {
        match subscription {
            RedisSubscriptionTarget::Channel(_) => Self::Channel,
            RedisSubscriptionTarget::Pattern(_) => Self::Pattern,
        }
    }

    /// The command that asks for the subscription.
    const fn command(self) -> &'static str {
        match self {
            Self::Channel => "SUBSCRIBE",
            Self::Pattern => "PSUBSCRIBE",
        }
    }

    /// The kind a RESP2 confirmation names in its first element.
    const fn confirmation(self) -> &'static [u8] {
        match self {
            Self::Channel => b"subscribe",
            Self::Pattern => b"psubscribe",
        }
    }

    /// The kind of push a RESP3 confirmation is.
    const fn push(self) -> PushKind {
        match self {
            Self::Channel => PushKind::Subscribe,
            Self::Pattern => PushKind::PSubscribe,
        }
    }

    /// Whether `response` confirms this subscription to `name` as the connection's only one.
    fn confirmed_by(self, response: &Value, name: &str) -> bool {
        match response {
            Value::Array(parts) => matches!(parts.as_slice(),
                [Value::BulkString(kind), Value::BulkString(subscribed), Value::Int(1)]
                if kind.as_slice() == self.confirmation() && subscribed == name.as_bytes()),
            Value::Push { kind, data } => {
                *kind == self.push()
                    && matches!(data.as_slice(),
                        [Value::BulkString(subscribed), Value::Int(1)]
                        if subscribed == name.as_bytes())
            }
            _ => false,
        }
    }
}

/// One message the subscription delivered, as the bytes Redis sent: the channel it was published
/// to, the pattern that matched it for a pattern subscription, and its payload.
///
/// Parsing moves the bytes out of the reply Redis's parser built, so a message costs no copy.
pub(super) struct DeliveredMessage {
    channel: Vec<u8>,
    pattern: Option<Vec<u8>>,
    payload: Vec<u8>,
}

/// A message prints none of its bytes, since its payload may be sensitive.
impl fmt::Debug for DeliveredMessage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeliveredMessage")
            .finish_non_exhaustive()
    }
}

impl DeliveredMessage {
    /// The message a RESP2 `message` or `pmessage` array, or a RESP3 `message` or `pmessage` push,
    /// carries. Any other value is not a delivered message.
    pub(super) fn from_value(value: Value) -> Option<Self> {
        match value {
            Value::Push { kind, data } => Self::from_parts(kind, data.into_iter()),
            Value::Array(parts) => {
                let mut parts = parts.into_iter();
                let kind = match parts.next()? {
                    Value::BulkString(kind) if kind == b"message" => PushKind::Message,
                    Value::BulkString(kind) if kind == b"pmessage" => PushKind::PMessage,
                    _ => return None,
                };
                Self::from_parts(kind, parts)
            }
            _ => None,
        }
    }

    /// The message a delivery of `kind` carries in `parts`: a pattern first for a pattern
    /// delivery, then the channel and the payload, and nothing after them.
    fn from_parts(kind: PushKind, mut parts: std::vec::IntoIter<Value>) -> Option<Self> {
        let pattern = match kind {
            PushKind::Message => None,
            PushKind::PMessage => Some(Self::bytes(parts.next()?)?),
            _ => return None,
        };
        let channel = Self::bytes(parts.next()?)?;
        let payload = Self::bytes(parts.next()?)?;
        if parts.next().is_some() {
            return None;
        }
        Some(Self {
            channel,
            pattern,
            payload,
        })
    }

    /// The bytes of a bulk string, the only form Redis sends a channel, a pattern or a payload in.
    fn bytes(value: Value) -> Option<Vec<u8>> {
        match value {
            Value::BulkString(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// The channel the message was published to.
    pub(super) fn channel(&self) -> &[u8] {
        &self.channel
    }

    /// The pattern that matched the message, which a channel subscription has none of.
    pub(super) fn pattern(&self) -> Option<&[u8]> {
        self.pattern.as_deref()
    }

    pub(super) fn payload(&self) -> &[u8] {
        &self.payload
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "ordinary in-memory protocol tests")
)]
mod tests {
    use std::{
        pin::Pin,
        task::{Context, Poll},
        time::Duration,
    };

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_connector::{ClientConfigKey, ClientConfigReader, DeadlineElapsed};
    use nervix_connector_redis_declarations::RedisDeclarations;
    use nervix_models::{ClientConfigEntry, RedisChannelName, RedisChannelPattern};
    use nervix_primitives::{
        sync::oneshot,
        task::{consume_budget, spawn},
        time::{Instant, advance, timeout},
    };
    use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, DuplexStream, ReadBuf};

    use super::*;
    use crate::pubsub::session::RedisDecoder;

    struct Peer {
        stream: DuplexStream,
        decoder: RedisDecoder,
        protocol: ProtocolVersion,
    }

    impl Peer {
        fn new(stream: DuplexStream, protocol: ProtocolVersion) -> Self {
            Self {
                stream,
                decoder: RedisDecoder::new(),
                protocol,
            }
        }

        async fn command(&mut self, expected: &[&str]) {
            let value = redis::parse_redis_value_async(&mut self.decoder, &mut self.stream)
                .await
                .assured("the client writes a complete Redis command to the in-memory peer");
            let arguments: Vec<String> =
                redis::from_redis_value(value).assured("the scripted commands have text arguments");
            let expected: Vec<String> = expected
                .iter()
                .map(|argument| (*argument).to_string())
                .collect();
            assert_eq!(arguments, expected);
        }

        async fn answer(&mut self, answer: &[u8]) {
            self.stream
                .write_all(answer)
                .await
                .assured("the subscription remains open while its peer answers");
        }

        async fn subscribe(&mut self) {
            self.command(&["SUBSCRIBE", "events"]).await;
            match self.protocol {
                ProtocolVersion::RESP2 => {
                    self.answer(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n")
                        .await
                }
                ProtocolVersion::RESP3 => {
                    self.answer(b">3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n")
                        .await
                }
                _ => panic!("the fixture constructs only RESP2 and RESP3 peers"),
            }
        }

        /// The marker that opens a subscription reply: an array in RESP2 and a push in RESP3.
        fn subscription_reply_marker(&self) -> u8 {
            match self.protocol {
                ProtocolVersion::RESP2 => b'*',
                ProtocolVersion::RESP3 => b'>',
                _ => panic!("the fixture constructs only RESP2 and RESP3 peers"),
            }
        }

        /// Confirms the subscription to `pattern` an ingestor asks for.
        async fn psubscribe(&mut self, pattern: &str) {
            self.command(&["PSUBSCRIBE", pattern]).await;
            let mut frame = vec![self.subscription_reply_marker()];
            frame.extend_from_slice(b"3\r\n$10\r\npsubscribe\r\n");
            Self::push_bulk(&mut frame, pattern.as_bytes());
            frame.extend_from_slice(b":1\r\n");
            self.answer(&frame).await;
        }

        /// Delivers `payload`, published to `channel`, as a match of `pattern`.
        async fn pmessage(&mut self, pattern: &[u8], channel: &[u8], payload: &[u8]) {
            let mut frame = vec![self.subscription_reply_marker()];
            frame.extend_from_slice(b"4\r\n$8\r\npmessage\r\n");
            for part in [pattern, channel, payload] {
                Self::push_bulk(&mut frame, part);
            }
            self.answer(&frame).await;
        }

        /// Appends `bytes` to `frame` as one RESP bulk string.
        fn push_bulk(frame: &mut Vec<u8>, bytes: &[u8]) {
            frame.push(b'$');
            frame.extend_from_slice(bytes.len().to_string().as_bytes());
            frame.extend_from_slice(b"\r\n");
            frame.extend_from_slice(bytes);
            frame.extend_from_slice(b"\r\n");
        }

        /// The frame of a message on `events` carrying `payload`.
        fn message_frame(&self, payload: &[u8]) -> Vec<u8> {
            let mut frame = vec![self.subscription_reply_marker()];
            frame.extend_from_slice(b"3\r\n$7\r\nmessage\r\n$6\r\nevents\r\n");
            Self::push_bulk(&mut frame, payload);
            frame
        }

        async fn message(&mut self, payload: u8) {
            let frame = self.message_frame(&[payload]);
            self.answer(&frame).await;
        }

        async fn ended(&mut self) {
            let mut rest = Vec::new();
            self.stream
                .read_to_end(&mut rest)
                .await
                .assured("the ingestor closes its in-memory transport without an I/O error");
        }
    }

    fn idle() -> ConfiguredDeadline {
        let entries = [ClientConfigEntry {
            key: "idle_timeout_ms".to_string(),
            value: "1000".to_string(),
        }];
        ConfiguredDeadline::idle(ClientConfigReader::for_connector::<RedisDeclarations>(
            &entries,
        ))
        .assured("one second is a positive schedulable deadline")
        .assured("the client declares its idle timeout")
    }

    /// A `max_message_size` every fixture message fits.
    fn largest() -> NonZeroUsize {
        NonZeroUsize::new(1024).assured("1,024 is nonzero")
    }

    /// The channel subscription every channel fixture confirms.
    fn events() -> RedisSubscriptionTarget {
        RedisSubscriptionTarget::Channel(
            RedisChannelName::parse("events").assured("a plain channel is within the bound"),
        )
    }

    /// A pattern subscription.
    fn pattern(text: &str) -> RedisSubscriptionTarget {
        RedisSubscriptionTarget::Pattern(
            RedisChannelPattern::parse(text).assured("the fixture pattern is within the bound"),
        )
    }

    /// The channel subscription of `client`, set up with no login or database.
    async fn subscribed(client: DuplexStream, max_message_size: NonZeroUsize) -> RedisSubscription {
        RedisSubscription::open(
            Box::new(client),
            &RedisConnectionInfo::default(),
            &events(),
            max_message_size,
            idle(),
        )
        .await
        .assured("the peer confirms the channel subscription")
    }

    /// The message the subscription's next read delivers.
    async fn next_message(subscription: &mut RedisSubscription) -> DeliveredMessage {
        match subscription
            .next_delivery()
            .await
            .assured("the peer delivers a message")
        {
            Delivery::Message(message) => message,
            Delivery::Oversized => panic!("the peer's message fits max_message_size"),
        }
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_subscription_reads_nothing_until_its_ingestor_asks() {
        // The transport holds 64 bytes in each direction, so the peer can write its third
        // 36-byte message only once something reads the first.
        let (client, server) = tokio::io::duplex(64);
        let (sent, all_sent) = oneshot::channel();
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP2);
            peer.subscribe().await;
            for payload in 1..=3 {
                peer.message(payload).await;
            }
            sent.send(())
                .assured("the test waits for the peer's messages");
            peer.ended().await;
        });
        let mut subscription = subscribed(client, largest()).await;
        let mut all_sent = std::pin::pin!(all_sent);
        assert!(
            timeout(Duration::from_secs(60), &mut all_sent)
                .await
                .is_err(),
            "nothing read the messages while the ingestor asked for none"
        );
        for payload in 1..=3 {
            let message = next_message(&mut subscription).await;
            assert_eq!(message.payload(), &[payload]);
        }
        all_sent
            .await
            .assured("the peer's last message is written once the first ones are read");
        drop(subscription);
        peer.await.assured("the peer observes transport closure");
    }

    #[nervix_primitives::test]
    async fn every_binary_payload_arrives_once_and_in_order() {
        let (client, server) = tokio::io::duplex(128);
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP2);
            peer.subscribe().await;
            for payload in 0..=u8::MAX {
                consume_budget().await;
                peer.message(payload).await;
            }
            peer.ended().await;
        });
        let mut subscription = subscribed(client, largest()).await;
        for payload in 0..=u8::MAX {
            consume_budget().await;
            let received = next_message(&mut subscription).await;
            assert_eq!(received.channel(), b"events");
            assert_eq!(received.pattern(), None);
            assert_eq!(received.payload(), &[payload]);
        }
        drop(subscription);
        peer.await.assured("the peer observes transport closure");
    }

    #[nervix_primitives::test]
    async fn a_message_above_max_message_size_is_read_past_and_the_next_one_arrives() {
        for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
            consume_budget().await;
            let (client, server) = tokio::io::duplex(256);
            let peer = spawn(async move {
                let mut peer = Peer::new(server, protocol);
                if protocol == ProtocolVersion::RESP3 {
                    peer.command(&["HELLO", "3"]).await;
                    peer.answer(b"%0\r\n").await;
                }
                peer.subscribe().await;
                peer.message(1).await;
                let oversized = peer.message_frame(&[b'x'; 4096]);
                peer.answer(&oversized).await;
                peer.message(2).await;
                peer.ended().await;
            });
            // The 37-byte frame of a one-byte message fits, and the 4,132-byte one does not.
            let max_message_size = NonZeroUsize::new(64).assured("64 is nonzero");
            let mut subscription = RedisSubscription::open(
                Box::new(client),
                &RedisConnectionInfo::default().set_protocol(protocol),
                &events(),
                max_message_size,
                idle(),
            )
            .await
            .assured("the peer confirms the channel subscription");
            assert_eq!(next_message(&mut subscription).await.payload(), &[1]);
            assert!(matches!(
                subscription.next_delivery().await,
                Ok(Delivery::Oversized)
            ));
            assert!(
                subscription.replies.buffered() <= 64 + 8 * 1024,
                "the reader held at most max_message_size and one read"
            );
            assert_eq!(next_message(&mut subscription).await.payload(), &[2]);
            drop(subscription);
            peer.await.assured("the peer observes transport closure");
        }
    }

    #[nervix_primitives::test]
    async fn a_read_the_host_cancels_loses_no_part_of_a_message() {
        let (client, server) = tokio::io::duplex(128);
        let (first_half_read, first_half_read_seen) = oneshot::channel();
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP2);
            peer.subscribe().await;
            let frame = peer.message_frame(b"split");
            let (first, second) = frame.split_at(frame.len() / 2);
            peer.answer(first).await;
            first_half_read_seen
                .await
                .assured("the test cancels a read after the first half");
            peer.answer(second).await;
            peer.ended().await;
        });
        let mut subscription = subscribed(client, largest()).await;
        // Each read is cancelled after one poll, until one of them has taken the first half.
        while subscription.replies.buffered() == 0 {
            let mut reading = std::pin::pin!(subscription.next_delivery());
            assert!(futures_util::poll!(&mut reading).is_pending());
            nervix_primitives::task::yield_now().await;
        }
        first_half_read
            .send(())
            .assured("the peer waits to send the second half");
        let message = next_message(&mut subscription).await;
        assert_eq!(message.payload(), b"split");
        drop(subscription);
        peer.await.assured("the peer observes transport closure");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_probe_a_cancelled_read_left_half_written_is_finished_before_reading_on() {
        // Each direction holds 8 bytes, so the 14-byte PING cannot be written in one go while
        // the peer is not reading.
        let (client, server) = tokio::io::duplex(8);
        let (probe_cancelled, probe_cancelled_seen) = oneshot::channel();
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP2);
            peer.subscribe().await;
            probe_cancelled_seen
                .await
                .assured("the test cancels the read that started the probe");
            peer.command(&["PING"]).await;
            peer.answer(b"*2\r\n$4\r\npong\r\n$0\r\n\r\n").await;
            peer.message(7).await;
            peer.ended().await;
        });
        let mut subscription = subscribed(client, largest()).await;
        {
            let mut reading = std::pin::pin!(subscription.next_delivery());
            assert!(futures_util::poll!(&mut reading).is_pending());
            // Half the idle bound passes in silence, so the read starts its probe and writes
            // what the transport takes of it.
            advance(Duration::from_millis(600)).await;
            assert!(futures_util::poll!(&mut reading).is_pending());
            assert!(futures_util::poll!(&mut reading).is_pending());
        }
        assert!(
            subscription.probe.pending(),
            "the cancelled read left part of its probe unwritten"
        );
        probe_cancelled
            .send(())
            .assured("the peer waits until the read is cancelled");
        let message = next_message(&mut subscription).await;
        assert_eq!(message.payload(), &[7]);
        assert!(!subscription.probe.pending());
        drop(subscription);
        peer.await
            .assured("the peer read one whole PING before the message");
    }

    #[nervix_primitives::test]
    async fn a_subscription_read_preserves_the_typed_server_rejection() {
        let (client, server) = tokio::io::duplex(128);
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP2);
            peer.subscribe().await;
            peer.answer(b"-NOPERM subscription permission revoked\r\n")
                .await;
            peer.ended().await;
        });
        let mut subscription = subscribed(client, largest()).await;
        let error = match subscription.next_delivery().await {
            Ok(_) => panic!("the peer rejected the read instead of delivering a message"),
            Err(error) => error,
        };
        let cause = error
            .downcast_ref::<redis::RedisError>()
            .assured("a server rejection retains the Redis driver's typed cause");
        assert_eq!(cause.code(), Some("NOPERM"));
        drop(subscription);
        peer.await
            .assured("the failed subscription releases its transport");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_delayed_quiet_timer_cannot_restart_the_idle_budget() {
        let (client, _peer) = tokio::io::duplex(128);
        let stream: RedisStream = Box::new(client);
        let (input, output) = tokio::io::split(stream);
        let mut subscription = RedisSubscription {
            input,
            output,
            replies: BoundedReplyReader::new(largest()),
            idle_timeout: idle(),
            probe: Probe::default(),
        };
        let started = Instant::now();
        let mut reading = std::pin::pin!(subscription.next_reply());
        assert!(futures_util::poll!(&mut reading).is_pending());
        advance(Duration::from_secs(2)).await;
        let error = reading
            .await
            .expect_err("the silent peer has exceeded the whole one-second idle budget");
        let cause = error
            .downcast_ref::<DeadlineElapsed>()
            .assured("the elapsed whole idle budget retains its typed cause");
        assert_eq!(cause.key, &ClientConfigKey::IDLE_TIMEOUT);
        assert_eq!(cause.bound, Duration::from_secs(1));
        assert_eq!(
            Instant::now().duration_since(started),
            Duration::from_secs(2)
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_healthy_idle_subscription_answers_probes_on_its_own_connection() {
        for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
            consume_budget().await;
            let (client, server) = tokio::io::duplex(128);
            let peer = spawn(async move {
                let mut peer = Peer::new(server, protocol);
                if protocol == ProtocolVersion::RESP3 {
                    peer.command(&["HELLO", "3"]).await;
                    peer.answer(b"%0\r\n").await;
                }
                peer.subscribe().await;
                for _ in 0..3 {
                    consume_budget().await;
                    peer.command(&["PING"]).await;
                    let reply: &[u8] = if protocol == ProtocolVersion::RESP3 {
                        b"+PONG\r\n"
                    } else {
                        b"*2\r\n$4\r\npong\r\n$0\r\n\r\n"
                    };
                    peer.answer(reply).await;
                }
                peer.message(u8::MAX).await;
                peer.ended().await;
            });
            let settings = RedisConnectionInfo::default().set_protocol(protocol);
            let mut subscription =
                RedisSubscription::open(Box::new(client), &settings, &events(), largest(), idle())
                    .await
                    .assured("the peer acknowledges its subscription");
            let message = next_message(&mut subscription).await;
            assert_eq!(message.payload(), &[u8::MAX]);
            drop(subscription);
            peer.await
                .assured("all three probes used the subscription socket");
        }
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn an_unanswered_probe_keeps_the_declared_idle_deadline_as_its_typed_cause() {
        let (client, server) = tokio::io::duplex(128);
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP2);
            peer.subscribe().await;
            peer.command(&["PING"]).await;
            peer.ended().await;
        });
        let mut subscription = subscribed(client, largest()).await;
        let error = subscription
            .next_delivery()
            .await
            .expect_err("the peer never answers PING");
        assert!(matches!(
            error.current_context(),
            RedisPubSubIngestorError::IdleProbe
        ));
        let deadline = error
            .downcast_ref::<DeadlineElapsed>()
            .assured("the idle failure retains its typed configured deadline");
        assert_eq!(deadline.key, &ClientConfigKey::IDLE_TIMEOUT);
        assert_eq!(deadline.bound, idle().bound());
        drop(subscription);
        peer.await
            .assured("the expired subscription closes its socket");
    }

    /// A socket that delivers nothing and takes no byte of what is written to it.
    struct TakesNoBytes;

    impl AsyncRead for TakesNoBytes {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for TakesNoBytes {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(0))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_probe_the_socket_takes_no_byte_of_fails_the_read_instead_of_retrying_it() {
        let stream: RedisStream = Box::new(TakesNoBytes);
        let (input, output) = tokio::io::split(stream);
        let mut subscription = RedisSubscription {
            input,
            output,
            replies: BoundedReplyReader::new(largest()),
            idle_timeout: idle(),
            probe: Probe::default(),
        };
        let error = match subscription.next_delivery().await {
            Ok(_) => panic!("a socket that delivers nothing has no message to read"),
            Err(error) => error,
        };
        assert!(matches!(
            error.current_context(),
            RedisPubSubIngestorError::IdleProbe
        ));
        let cause = error
            .downcast_ref::<io::Error>()
            .assured("the refused probe keeps the socket's I/O cause");
        assert_eq!(cause.kind(), io::ErrorKind::WriteZero);
        assert!(
            subscription.probe.pending(),
            "no byte of the PING was written"
        );
    }

    #[nervix_primitives::test]
    async fn both_protocols_authenticate_select_the_database_and_preserve_messages() {
        for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
            consume_budget().await;
            let (client, server) = tokio::io::duplex(128);
            let peer = spawn(async move {
                let mut peer = Peer::new(server, protocol);
                match protocol {
                    ProtocolVersion::RESP2 => {
                        peer.command(&["AUTH", "alice", "fixture-password"]).await;
                        peer.answer(b"+OK\r\n").await;
                    }
                    ProtocolVersion::RESP3 => {
                        peer.command(&["HELLO", "3", "AUTH", "alice", "fixture-password"])
                            .await;
                        peer.answer(b"%0\r\n").await;
                    }
                    _ => panic!("the fixture constructs only RESP2 and RESP3 peers"),
                }
                peer.command(&["SELECT", "3"]).await;
                peer.answer(b"+OK\r\n").await;
                peer.subscribe().await;
                peer.message(73).await;
                peer.ended().await;
            });
            let settings = RedisConnectionInfo::default()
                .set_protocol(protocol)
                .set_username("alice")
                .set_password("fixture-password")
                .set_db(3);
            let mut subscription =
                RedisSubscription::open(Box::new(client), &settings, &events(), largest(), idle())
                    .await
                    .assured("the peer accepts the configured authentication and database");
            let message = next_message(&mut subscription).await;
            assert_eq!(message.payload(), &[73]);
            drop(subscription);
            peer.await
                .assured("the peer observes the authenticated connection ending");
        }
    }

    #[nervix_primitives::test]
    async fn a_setup_reply_above_max_message_size_is_refused_and_named() {
        let (client, server) = tokio::io::duplex(256);
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP3);
            peer.command(&["HELLO", "3"]).await;
            let mut hello = b"%1\r\n$6\r\nserver\r\n$100\r\n".to_vec();
            hello.extend_from_slice(&[b'r'; 100]);
            hello.extend_from_slice(b"\r\n");
            peer.answer(&hello).await;
            peer.ended().await;
        });
        let error = RedisSubscription::open(
            Box::new(client),
            &RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP3),
            &events(),
            NonZeroUsize::new(64).assured("64 is nonzero"),
            idle(),
        )
        .await
        .expect_err("the HELLO reply is longer than max_message_size");
        assert!(matches!(
            error.current_context(),
            RedisPubSubIngestorError::OversizedReply {
                operation: "HELLO",
                max_message_size,
            } if max_message_size.get() == 64
        ));
        peer.await
            .assured("the refused subscription releases its transport");
    }

    #[nervix_primitives::test]
    async fn a_setup_answer_other_than_success_is_refused_and_named() {
        /// A setup step and the operation its refusal names.
        struct SetupStep {
            settings: RedisConnectionInfo,
            command: &'static [&'static str],
            operation: &'static str,
        }
        let steps = [
            SetupStep {
                settings: RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP3),
                command: &["HELLO", "3"],
                operation: "HELLO",
            },
            SetupStep {
                settings: RedisConnectionInfo::default()
                    .set_username("alice")
                    .set_password("fixture-password"),
                command: &["AUTH", "alice", "fixture-password"],
                operation: "AUTH",
            },
            SetupStep {
                settings: RedisConnectionInfo::default().set_db(3),
                command: &["SELECT", "3"],
                operation: "SELECT",
            },
        ];
        for step in steps {
            consume_budget().await;
            let (client, server) = tokio::io::duplex(128);
            let protocol = step.settings.protocol();
            let command = step.command;
            let peer = spawn(async move {
                let mut peer = Peer::new(server, protocol);
                peer.command(command).await;
                // An integer is neither the success nor an error the step expects.
                peer.answer(b":1\r\n").await;
                peer.ended().await;
            });
            let error = RedisSubscription::open(
                Box::new(client),
                &step.settings,
                &events(),
                largest(),
                idle(),
            )
            .await
            .expect_err("the peer answers setup with neither success nor an error");
            assert!(
                matches!(
                    error.current_context(),
                    RedisPubSubIngestorError::UnexpectedResponse { operation }
                        if *operation == step.operation
                ),
                "{}: {error:?}",
                step.operation
            );
            peer.await
                .assured("the refused subscription releases its transport");
        }
    }

    #[nervix_primitives::test]
    async fn a_pattern_subscription_hands_over_each_channel_with_the_pattern_that_matched_it() {
        for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
            consume_budget().await;
            let (client, server) = tokio::io::duplex(256);
            let peer = spawn(async move {
                let mut peer = Peer::new(server, protocol);
                if protocol == ProtocolVersion::RESP3 {
                    peer.command(&["HELLO", "3"]).await;
                    peer.answer(b"%0\r\n").await;
                }
                peer.psubscribe("orders.*").await;
                peer.pmessage(b"orders.*", b"orders.eu", b"eu").await;
                peer.pmessage(b"orders.*", b"orders.\xff", b"binary").await;
                peer.ended().await;
            });
            let settings = RedisConnectionInfo::default().set_protocol(protocol);
            let mut subscription = RedisSubscription::open(
                Box::new(client),
                &settings,
                &pattern("orders.*"),
                largest(),
                idle(),
            )
            .await
            .assured("the peer confirms the pattern subscription");
            let first = next_message(&mut subscription).await;
            assert_eq!(first.channel(), b"orders.eu");
            assert_eq!(first.pattern(), Some(&b"orders.*"[..]));
            assert_eq!(first.payload(), b"eu");
            let second = next_message(&mut subscription).await;
            assert_eq!(second.channel(), b"orders.\xff");
            assert_eq!(second.pattern(), Some(&b"orders.*"[..]));
            assert_eq!(second.payload(), b"binary");
            drop(subscription);
            peer.await
                .assured("the peer observes the pattern subscription ending");
        }
    }

    #[nervix_primitives::test]
    async fn a_reply_other_than_this_subscriptions_confirmation_is_refused() {
        // A confirmation of a channel subscription, then a plain status reply that confirms no
        // subscription at all.
        let replies: [&'static [u8]; 2] = [
            b"*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n",
            b"+OK\r\n",
        ];
        for reply in replies {
            consume_budget().await;
            let (client, server) = tokio::io::duplex(128);
            let peer = spawn(async move {
                let mut peer = Peer::new(server, ProtocolVersion::RESP2);
                peer.command(&["PSUBSCRIBE", "events"]).await;
                peer.answer(reply).await;
                peer.ended().await;
            });
            let error = match RedisSubscription::open(
                Box::new(client),
                &RedisConnectionInfo::default(),
                &pattern("events"),
                largest(),
                idle(),
            )
            .await
            {
                Ok(_) => panic!("only a psubscribe confirmation confirms a pattern subscription"),
                Err(error) => error,
            };
            assert!(matches!(
                error.current_context(),
                RedisPubSubIngestorError::UnexpectedResponse {
                    operation: "PSUBSCRIBE"
                }
            ));
            peer.await
                .assured("the refused subscription releases its transport");
        }
    }

    #[nervix_primitives::test]
    async fn a_reply_that_is_neither_a_delivery_nor_a_probe_answer_ends_the_subscription() {
        let (client, server) = tokio::io::duplex(128);
        let peer = spawn(async move {
            let mut peer = Peer::new(server, ProtocolVersion::RESP2);
            peer.subscribe().await;
            peer.answer(b"*3\r\n$11\r\nunsubscribe\r\n$6\r\nevents\r\n:0\r\n")
                .await;
            peer.ended().await;
        });
        let mut subscription = subscribed(client, largest()).await;
        let error = match subscription.next_delivery().await {
            Ok(_) => panic!("an unsubscribe confirmation is not a delivered message"),
            Err(error) => error,
        };
        assert!(matches!(
            error.current_context(),
            RedisPubSubIngestorError::UnexpectedResponse {
                operation: "receiving a subscription message"
            }
        ));
        drop(subscription);
        peer.await
            .assured("the ended subscription releases its transport");
    }

    #[test]
    fn only_a_complete_channel_or_pattern_delivery_is_a_delivered_message() {
        let bulk = |bytes: &[u8]| Value::BulkString(bytes.to_vec());
        let delivered = DeliveredMessage::from_value(Value::Array(vec![
            bulk(b"pmessage"),
            bulk(b"o*"),
            bulk(b"orders"),
            bulk(b"payload"),
        ]))
        .assured("a RESP2 pattern delivery carries a message");
        assert_eq!(delivered.pattern(), Some(&b"o*"[..]));
        assert_eq!(delivered.channel(), b"orders");
        assert_eq!(delivered.payload(), b"payload");
        assert_eq!(
            format!("{delivered:?}"),
            "DeliveredMessage { .. }",
            "a delivery prints none of its pattern, channel or payload bytes"
        );
        let pushed = DeliveredMessage::from_value(Value::Push {
            kind: PushKind::Message,
            data: vec![bulk(b"orders"), bulk(b"payload")],
        })
        .assured("a RESP3 channel delivery carries a message");
        assert_eq!(pushed.pattern(), None);
        assert_eq!(pushed.channel(), b"orders");
        assert_eq!(pushed.payload(), b"payload");
        for value in [
            Value::Array(vec![bulk(b"message"), bulk(b"orders")]),
            Value::Array(vec![
                bulk(b"message"),
                bulk(b"orders"),
                bulk(b"payload"),
                bulk(b"extra"),
            ]),
            Value::Array(vec![bulk(b"subscribe"), bulk(b"orders"), Value::Int(1)]),
            Value::Array(vec![bulk(b"message"), Value::Int(1), bulk(b"payload")]),
            Value::Push {
                kind: PushKind::SMessage,
                data: vec![bulk(b"orders"), bulk(b"payload")],
            },
            Value::SimpleString("PONG".to_string()),
        ] {
            assert!(
                DeliveredMessage::from_value(value).is_none(),
                "only a complete channel or pattern delivery is a message"
            );
        }
    }
}
