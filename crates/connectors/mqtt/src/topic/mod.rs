//! MQTT topic transport and the topic emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The shared MQTT client options and broker dialer, and the topic emitter. The emitter
//!   prepares its client from its typed plan during `open`, starts its event-loop task on `resume`,
//!   and signals that task to end on `close` or drop. The task applies the plan's reconnect backoff
//!   and reports transient connection status through the host handle. The emitter owns publication
//!   quality of service, retain flags and MQTT 5 properties, rejection at the broker's Maximum
//!   Packet Size, QoS 0 publishes the client still holds, and classification of broker confirmations.
//!   The ingestor submodule owns subscriptions, demand-driven reads and acknowledgements on its connection.
//! - **Depends on.** The connector contract, DNS and status services supplied by its host handles,
//!   typed vocabulary values, `error-stack`, Tokio and `rumqttc`.
//! - **Must not know.** Runtime batches, relays, branches, placement, registry state, host record
//!   retry or flush scheduling, or another connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        status,
        reason = "the MQTT topic emitter dials its broker through its node's resolver and \
                  publishes the connection status and error events of its event loop"
    )
)]

mod client_options;
mod connection;
mod ingestor;
mod publication;
impl nervix_connector::ConnectorDeclarations for MqttTopicEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_mqtt_declarations::MqttDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for MqttTopicEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = MqttTopicEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod scripted_broker;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_fixtures;

use std::{
    collections::VecDeque,
    future::Future,
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    time::Duration,
};

use arch_into::ArchInto as _;
use async_trait::async_trait;
use client_options::MqttClientOptions;
pub use client_options::{MqttClientOptionsError, MqttDefaultClientId};
pub use connection::MqttConnectionError;
use error_stack::{Report, ResultExt as _};
use futures_util::FutureExt as _;
pub use ingestor::{
    MqttClientIdError, MqttTopicIngestor, MqttTopicIngestorError, MqttTopicIngestorMessage,
    MqttTopicIngestorPlan, MqttTopicIngestorPosition, MqttTopicIngestorSessions,
    MqttTopicIngestorSettings,
};
use meticulous::{OptionExt as _, ResultExt as _};
#[cfg(test)]
use nervix_connector::EmitterConnector as _;
use nervix_connector::{
    AckConfirmation, BrokerAnswer, BrokerVerdict, ConfirmationWindow, EmitterFinish,
    EmitterFinishError, EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError,
    EmitterRecord, EmitterRecordId, EmitterStartResult, EmitterWriteError, ParsedRetryPolicy,
    PerRecordOutcome, RecordEmitter, RejectedEmitterMember, next_retry_delay,
};
use nervix_dns::DnsResolver;
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, ExternalErrorCode, ExternalResponseCode,
    MQTT_EMITTER_REASON_CODES, MQTT_MAX_REMAINING_LENGTH, MqttTopicName, PropertyType, Timestamp,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
        watch,
    },
    task::unconstrained,
    time::{Instant, sleep, timeout_at},
};
use nervix_recovery::Discarded as _;
use publication::MqttPublishProperties;
use rumqttc::{
    AsyncClient, ClientError as MqttClientError, ConnAck, Event, Incoming, InvalidTopic,
    PublishNotice, PublishNoticeError, PublishOptions, SessionMode, ValidatedTopic,
};
#[cfg(test)]
use rumqttc::{PubAckReason as MqttPubAckReason, PubRecReason as MqttPubRecReason};
use thiserror::Error;
use tracing::warn;

/// The quality of service an MQTT emitter publishes at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MqttPublishingMode {
    Qos0,
    Qos1(AckConfirmation),
    Qos2(AckConfirmation),
}

impl MqttPublishingMode {
    fn publish_options(self) -> PublishOptions {
        match self {
            Self::Qos0 => PublishOptions::at_most_once(),
            Self::Qos1(_) => PublishOptions::at_least_once(),
            Self::Qos2(_) => PublishOptions::exactly_once(),
        }
    }
}

/// What one MQTT emitter publishes through: its client entries, topic, quality of service, the
/// backoff its event loop reconnects on, and the client id to use when the configuration declares
/// none.
///
/// The node resolver every connection resolves the broker host through reaches the emitter through
/// its host handle.
pub struct MqttTopicEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub topic: MqttTopicName,
    pub mode: MqttPublishingMode,
    pub retry_policy: ParsedRetryPolicy,
    pub retry_settings: nervix_connector::RetryBackoffSettings,
    pub default_client_id: MqttDefaultClientId,
}

pub struct MqttTopicEmitter {
    client: AsyncClient,
    topic: MqttTopicName,
    mode: MqttPublishingMode,
    framing: MqttPublishFraming,
    broker_limit: Arc<MqttBrokerPacketLimit>,
    /// The QoS 0 publishes the client took and has not yet sent, which stay empty under QoS 1
    /// and 2.
    unsent: MqttUnsentPublishes,
    eventloop_shutdown: watch::Sender<bool>,
    eventloop: Option<Box<MqttEventLoopStart>>,
}

/// Why one record is not a PUBLISH packet this emitter can send.
#[derive(Debug, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the emitter projects these refusals into per-record destination-limit and \
                  validation rejections"
    )
)]
enum MqttRecordError {
    #[error(
        "MQTT PUBLISH packet of {packet_bytes} bytes exceeds the broker's maximum packet size of \
         {maximum} bytes"
    )]
    PacketTooLarge {
        packet_bytes: usize,
        maximum: NonZeroU32,
    },
    #[error(
        "MQTT PUBLISH with a {payload_bytes}-byte payload does not fit the largest packet the \
         protocol can express"
    )]
    BeyondProtocol { payload_bytes: usize },
    #[error("MQTT PUBLISH field '{field}' of {bytes} bytes exceeds its 65535-byte wire limit")]
    PropertyLength { field: &'static str, bytes: usize },
    #[error("MQTT PUBLISH field '{field}' contains NUL")]
    PropertyNul { field: &'static str },
    #[error("MQTT PUBLISH response_topic must name one nonempty literal topic")]
    ResponseTopic,
    #[error("MQTT PUBLISH property '{name}' does not accept a value of type {actual}")]
    PropertyType {
        name: &'static str,
        actual: PropertyType,
    },
}

type MqttRecordResult<T> = Result<T, Report<MqttRecordError>>;

impl MqttRecordError {
    /// The rejection of record `record`, which `error` refuses before it is handed over, so no
    /// broker answered it with a code: a packet larger than the broker or the protocol takes is
    /// over the destination's limit, and every other refusal names a value the packet cannot
    /// carry.
    fn rejected(
        error: &Report<Self>,
        record: EmitterRecordId,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        let message = format!("{error:#}");
        match error.current_context() {
            Self::PacketTooLarge { .. } | Self::BeyondProtocol { .. } => {
                RejectedEmitterMember::over_destination_limit(record, occurred_at, message, None)
            }
            Self::PropertyLength { .. }
            | Self::PropertyNul { .. }
            | Self::ResponseTopic
            | Self::PropertyType { .. } => {
                RejectedEmitterMember::unrepresentable(record, occurred_at, message)
            }
        }
    }
}

/// What the client writes around every payload this emitter publishes, which its topic and quality
/// of service fix for the emitter's lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MqttPublishFraming {
    /// The variable header in front of the payload: the topic's two-byte length prefix and its
    /// bytes, and the packet identifier QoS 1 and 2 carry. The property section is record-local.
    variable_header_bytes: usize,
}

impl MqttPublishFraming {
    fn new(topic: &MqttTopicName, mode: MqttPublishingMode) -> Self {
        #[cfg_attr(
            nervix_lint,
            nervix::constant(
                fixed,
                reason = "MQTT prefixes the PUBLISH topic name, a UTF-8 encoded string, with a \
                          two-byte length"
            )
        )]
        const TOPIC_LENGTH_PREFIX_BYTES: usize = 2;
        const IN_MEMORY: &str = "a topic name and a few framing bytes fit in usize";
        let packet_identifier_bytes = match mode {
            MqttPublishingMode::Qos0 => 0,
            MqttPublishingMode::Qos1(_) | MqttPublishingMode::Qos2(_) => 2,
        };
        let topic_bytes = TOPIC_LENGTH_PREFIX_BYTES
            .checked_add(topic.as_str().len())
            .assured(IN_MEMORY);
        let variable_header_bytes = topic_bytes
            .checked_add(packet_identifier_bytes)
            .assured(IN_MEMORY);
        Self {
            variable_header_bytes,
        }
    }

    /// The size of the whole PUBLISH packet the client writes for a payload of `payload_bytes`:
    /// the fixed header byte, the Remaining Length, the variable header and the payload.
    fn packet_bytes(
        self,
        payload_bytes: usize,
        properties_bytes: usize,
    ) -> MqttRecordResult<usize> {
        const BOUNDED: &str = "the remaining length was checked against the MQTT maximum above";
        let mut remaining = self
            .variable_header_bytes
            .checked_add(Self::length_bytes(properties_bytes));
        if let Some(bytes) = remaining {
            remaining = bytes.checked_add(properties_bytes);
        }
        if let Some(bytes) = remaining {
            remaining = bytes.checked_add(payload_bytes);
        }
        let Some(remaining_bytes) = remaining else {
            return Err(Report::new(MqttRecordError::BeyondProtocol {
                payload_bytes,
            }));
        };
        let remaining_length: u64 = remaining_bytes.arch_into();
        if remaining_length > MQTT_MAX_REMAINING_LENGTH {
            return Err(Report::new(MqttRecordError::BeyondProtocol {
                payload_bytes,
            }));
        }
        let length_bytes = Self::length_bytes(remaining_bytes);
        let fixed_header_bytes = length_bytes.checked_add(1).verified(BOUNDED);
        let packet_bytes = remaining_bytes
            .checked_add(fixed_header_bytes)
            .verified(BOUNDED);
        Ok(packet_bytes)
    }

    /// The MQTT variable byte integer's width. A value above its four-byte range is rejected by
    /// `packet_bytes` before a measured packet is returned.
    fn length_bytes(value: usize) -> usize {
        match value {
            0..=127 => 1,
            128..=16_383 => 2,
            16_384..=2_097_151 => 3,
            _ => 4,
        }
    }
}

/// The Maximum Packet Size the broker declared in the CONNACK of the client's current connection.
///
/// The broker declares it on every connection, and a reconnect may change or withdraw it, so the
/// event loop replaces it with each CONNACK and a publish reads the latest one. The atomic holds
/// the declared size, or zero while the broker has declared none: MQTT forbids a Maximum Packet
/// Size of zero, so zero never stands for a declared value. It is a single independent value, so
/// relaxed ordering is its whole contract.
#[derive(Debug, Default)]
struct MqttBrokerPacketLimit(AtomicU32);

impl MqttBrokerPacketLimit {
    /// The value the atomic holds while the broker has declared no maximum.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "MQTT forbids a Maximum Packet Size of zero, so the packed atomic reserves \
                      zero to encode an undeclared maximum"
        )
    )]
    const UNDECLARED: u32 = 0;

    fn declare(&self, connack: &ConnAck) {
        let declared = match &connack.properties {
            Some(properties) => properties.max_packet_size,
            None => None,
        };
        self.0
            .store(declared.unwrap_or(Self::UNDECLARED), Ordering::Relaxed);
    }

    fn declared(&self) -> Option<NonZeroU32> {
        NonZeroU32::new(self.0.load(Ordering::Relaxed))
    }

    /// Accepts a PUBLISH packet of `packet_bytes` bytes, or names the declared maximum it exceeds.
    fn admit(&self, packet_bytes: usize) -> MqttRecordResult<()> {
        let Some(maximum) = self.declared() else {
            return Ok(());
        };
        let maximum_bytes: usize = maximum.get().arch_into();
        if packet_bytes <= maximum_bytes {
            return Ok(());
        }
        Err(Report::new(MqttRecordError::PacketTooLarge {
            packet_bytes,
            maximum,
        }))
    }
}

/// The broker's answer for one QoS 1 or 2 record, which resolves when its `PUBACK` or the last
/// packet of its QoS 2 handshake arrives, or when the client gives the record up.
type MqttAnswer = Pin<Box<dyn Future<Output = BrokerAnswer> + Send>>;

/// The reason code a broker answered a publish with, when it sent an answer.
fn notice_reason_byte(error: &PublishNoticeError) -> Option<u8> {
    match error {
        PublishNoticeError::V5PubAck(reason) => reason_byte(*reason),
        PublishNoticeError::V5PubRec(reason) => reason_byte(*reason),
        PublishNoticeError::V5PubComp(reason) => reason_byte(*reason),
        // Every other ending is the client's own: no broker answered it with a reason code.
        _ => None,
    }
}

/// rumqttc decodes that byte into its typed reason and keeps no public way back to it, so the byte
/// is found among the 256 values one byte holds, through rumqttc's own decoding of each.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "decodes a byte through the external MQTT driver's reason type and compares the \
                  decoded reasons; neither waits nor owns runtime state"
    )
)]
fn reason_byte<R>(reason: R) -> Option<u8>
where
    R: TryFrom<u8> + PartialEq,
{
    for value in u8::MIN..=u8::MAX {
        let Ok(decoded) = R::try_from(value) else {
            continue;
        };
        if decoded == reason {
            return Some(value);
        }
    }
    None
}

/// The flush of one QoS 0 publish the client took, which ends once the client's event loop has
/// written the publish and flushed the connection, or failed to: the write or the flush failed, or
/// a clean session's next connection dropped the publish a lost connection left behind.
type MqttFlush = Pin<Box<dyn Future<Output = Result<(), PublishNoticeError>> + Send>>;

/// The QoS 0 publishes an emitter reported delivered that its client has not yet sent.
///
/// A QoS 0 record is delivered once the client takes it, and the client's event loop writes it to
/// the broker connection afterwards: at once while it is connected, or once it connects again. The
/// emitter keeps the flush of every publish the client took until that flush ends, so finishing the
/// emitter can wait for what the client still holds. Dropping the ended flushes at the start of each
/// publish keeps one flush for each publish the client still holds: the one request its queue
/// takes, and those a lost connection left for the next.
#[derive(Default)]
struct MqttUnsentPublishes {
    flushes: VecDeque<MqttFlush>,
}

impl MqttUnsentPublishes {
    fn hold(&mut self, flush: MqttFlush) {
        self.flushes.push_back(flush);
    }

    /// Drops every flush that has ended, without waiting, and answers the first failure among
    /// them. Visiting each flush once leaves every pending one held even if a surrounding finish
    /// is cancelled.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "polls the MQTT driver's flush notices without waiting; their \
                      implementations belong to the driver"
        )
    )]
    fn drop_ended(&mut self) -> Option<PublishNoticeError> {
        let mut failure = None;
        let flushes = std::mem::take(&mut self.flushes);
        for mut flush in flushes {
            match unconstrained(&mut flush).now_or_never() {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    if failure.is_none() {
                        failure = Some(error);
                    }
                }
                None => self.flushes.push_back(flush),
            }
        }
        failure
    }

    /// Drops the flushes that ended while the client was not being finished. One that failed lost
    /// its publish with the connection whose failure the event loop reported.
    fn drop_settled(&mut self) {
        self.drop_ended().discarded(
            "the event loop reported the lost connection that failed the flush as the emitter's \
             transient error and an error event",
        );
    }

    /// Waits until the client has sent every publish it still holds, or `deadline` passes.
    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        self.drop_settled();
        if self.flushes.is_empty() {
            return Ok(EmitterFinish::NothingHeld);
        }
        let mut failure = None;
        while let Some(flush) = self.flushes.front_mut() {
            nervix_primitives::task::consume_budget().await;
            let waited = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout_at(deadline, flush)
            )
            .await;
            let Ok(ended) = waited else {
                let failed = self.drop_ended();
                if failure.is_none() {
                    failure = failed;
                }
                break;
            };
            self.flushes.pop_front();
            if let Err(error) = ended
                && failure.is_none()
            {
                failure = Some(error);
            }
        }
        self.finish_outcome(failure)
    }

    /// What a finish that saw `failure` among the flushes it waited for answers: the count still
    /// held when its deadline passed, then a failed flush, then a flush of everything held.
    fn finish_outcome(&self, failure: Option<PublishNoticeError>) -> EmitterFinishResult {
        if !self.flushes.is_empty() {
            let unsent = EmitterFinishError::Unsent {
                connector: ConnectorKind::Mqtt.keyword(),
                records: self.flushes.len().arch_into(),
            };
            let report = match failure {
                Some(error) => Report::new(error).change_context(unsent),
                None => Report::new(unsent),
            };
            return Err(report);
        }
        match failure {
            Some(error) => Err(
                Report::new(error).change_context(EmitterFinishError::Flush {
                    connector: ConnectorKind::Mqtt.keyword(),
                }),
            ),
            None => Ok(EmitterFinish::Flushed),
        }
    }
}

/// The delay before the event loop's next reconnect attempt, doubling up to the declared ceiling.
struct MqttReconnectBackoff {
    settings: nervix_connector::RetryBackoffSettings,
    policy: ParsedRetryPolicy,
    next: Duration,
}

impl MqttReconnectBackoff {
    fn from_policy(
        policy: ParsedRetryPolicy,
        settings: nervix_connector::RetryBackoffSettings,
    ) -> Self {
        Self {
            policy,
            settings,
            next: policy.backoff,
        }
    }

    fn reset(&mut self) {
        self.next = self.policy.backoff;
    }

    fn take_next_delay(&mut self, outcome: ConnectorOutcome) -> Duration {
        if outcome == ConnectorOutcome::Misconfiguration {
            return self.policy.max_backoff;
        }
        let delay = self.next;
        self.next = next_retry_delay(self.next, self.policy, self.settings);
        delay
    }
}

struct MqttEventLoopStart {
    retry_settings: nervix_connector::RetryBackoffSettings,
    eventloop: rumqttc::EventLoop,
    eventloop_shutdown_rx: watch::Receiver<bool>,
    retry_policy: ParsedRetryPolicy,
    declared_limit: Arc<MqttBrokerPacketLimit>,
    host: EmitterHost,
}

impl MqttEventLoopStart {
    fn start(self) {
        let Self {
            mut eventloop,
            mut eventloop_shutdown_rx,
            retry_policy,
            retry_settings,
            declared_limit,
            host,
        } = self;
        nervix_primitives::task::spawn(async move {
            let mut backoff = MqttReconnectBackoff::from_policy(retry_policy, retry_settings);
            loop {
                nervix_primitives::task::consume_budget().await;
                let polled = nervix_primitives::select! {
                    changed = eventloop_shutdown_rx.changed() => {
                        if changed.is_err() || *eventloop_shutdown_rx.borrow() {
                            break;
                        }
                        continue;
                    }
                    polled = eventloop.poll() => polled,
                };
                match polled {
                    Ok(Event::Incoming(Incoming::ConnAck(connack))) => {
                        declared_limit.declare(&connack);
                        backoff.reset();
                        host.clear_connector_error();
                    }
                    Ok(Event::Incoming(_) | Event::Outgoing(_) | Event::Auth(_)) => {
                        backoff.reset();
                        host.clear_connector_error();
                    }
                    Err(error) => {
                        let failure = MqttConnectionError::report(error);
                        let outcome = failure.current_context().outcome();
                        let reason = format!("{failure:#}");
                        let connector = ConnectorKind::Mqtt.keyword();
                        let wait = backoff.take_next_delay(outcome);
                        let event = if outcome == ConnectorOutcome::Misconfiguration {
                            if let Err(status) = host.record_misconfiguration(reason.clone(), wait)
                            {
                                host.report_error(format!("{status:#}"));
                            }
                            "connection is misconfigured"
                        } else {
                            host.record_transient_error(reason.clone(), wait);
                            "event loop failed"
                        };
                        host.report_error(format!(
                            "{connector} {event}; reconnecting in {}: {reason}",
                            humantime::format_duration(wait),
                        ));
                        warn!(
                            error = %reason,
                            retry_in = %humantime::format_duration(wait),
                            "{connector} emitter event loop reconnecting"
                        );
                        nervix_primitives::select! {
                            changed = eventloop_shutdown_rx.changed() => {
                                if changed.is_err() || *eventloop_shutdown_rx.borrow() {
                                    break;
                                }
                            }
                            _ = nervix_primitives::declare_timer!(retry, "Emitter event loop sleeps between reconnect attempts to the broker", setting = "RETRY POLICY BACKOFF, MAX" => sleep(wait)) => {}
                        }
                    }
                }
            }
        });
    }
}

impl MqttTopicEmitter {
    fn prepare(config: MqttTopicEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its configuration says.
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: ConnectorKind::Mqtt.keyword(),
        })?;
        let mode = config.mode;
        let (client, eventloop) =
            Self::client_from_config(&config.config, &config.default_client_id, mode, dns)?;
        let retry_policy = config.retry_policy;
        let broker_limit = Arc::new(MqttBrokerPacketLimit::default());
        let declared_limit = broker_limit.clone();
        let (eventloop_shutdown, eventloop_shutdown_rx) = watch::channel(false);
        let eventloop = Some(Box::new(MqttEventLoopStart {
            retry_settings: config.retry_settings,
            eventloop,
            eventloop_shutdown_rx,
            retry_policy,
            declared_limit,
            host,
        }));
        ValidatedTopic::new(config.topic.as_str()).map_err(Self::topic_validation_error)?;
        let framing = MqttPublishFraming::new(&config.topic, mode);
        Ok(Self {
            client,
            topic: config.topic,
            mode,
            framing,
            broker_limit,
            unsent: MqttUnsentPublishes::default(),
            eventloop_shutdown,
            eventloop,
        })
    }

    /// The client and event loop of the connection `config` declares: the options it shares with
    /// every ingestor, completed with the session the emitter's quality of service needs and room
    /// for the publishes its confirmation window lets wait.
    fn client_from_config(
        config: &[ClientConfigEntry],
        default_client_id: &MqttDefaultClientId,
        mode: MqttPublishingMode,
        dns: DnsResolver,
    ) -> EmitterStartResult<(AsyncClient, rumqttc::EventLoop)> {
        let invalid = || EmitterOpenError::InvalidConfiguration {
            connector: ConnectorKind::Mqtt.keyword(),
        };
        let mut client = MqttClientOptions::from_config(config, default_client_id.as_str())
            .change_context_lazy(invalid)?;
        let session = match mode {
            MqttPublishingMode::Qos0 => SessionMode::Clean,
            MqttPublishingMode::Qos1 { .. } | MqttPublishingMode::Qos2 { .. } => {
                SessionMode::Persistent
            }
        };
        client.options_mut().set_session_mode(session);
        let incoming = u32::try_from(nervix_models::MQTT_EMITTER_INCOMING_PACKET_BYTES)
            .assured("the vocabulary's emitter packet bound fits MQTT's Four Byte Integer");
        client.options_mut().set_max_packet_size(Some(incoming));
        let request_capacity = match mode {
            MqttPublishingMode::Qos0 => NonZeroUsize::MIN,
            MqttPublishingMode::Qos1(confirmation) | MqttPublishingMode::Qos2(confirmation) => {
                confirmation.max_in_flight
            }
        };
        let options = client.dialing_through(dns);
        AsyncClient::builder(options)
            .capacity(request_capacity.get())
            .try_build()
            .map_err(|error| Report::new(error).change_context(invalid()))
    }

    /// Validates one owned envelope and admits its complete packet before the driver takes it.
    fn prepare_options(&self, record: &mut EmitterRecord) -> MqttRecordResult<PublishOptions> {
        let properties = MqttPublishProperties::new(
            std::mem::take(&mut record.envelope.properties),
            std::mem::take(&mut record.headers),
        )?;
        let packet_bytes = self
            .framing
            .packet_bytes(record.payload.len(), properties.encoded_bytes())?;
        self.broker_limit.admit(packet_bytes)?;
        Ok(properties.into_options(self.mode, record.envelope.retain))
    }

    /// Whether the client refused to take a record because of the record itself, so handing it over
    /// again cannot succeed.
    fn is_record_client_rejection(error: &MqttClientError) -> bool {
        matches!(error, MqttClientError::InvalidRequest(_))
    }

    /// The rejection of record `record`, which the client refused to take as an invalid request,
    /// one whose topic MQTT cannot publish to, before any broker saw it.
    fn client_rejection(
        error: &MqttClientError,
        record: EmitterRecordId,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::unrepresentable(record, occurred_at, format!("{error:#}"))
    }

    /// The broker's answer for a QoS 1 or 2 record whose handshake ended as `completion`.
    ///
    /// A completed handshake confirms the record. The declared reason codes distinguish a
    /// terminal record refusal from a configuration failure or an ordinary retry.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "the typed publish completion selects the declared record or retry outcome"
        )
    )]
    fn broker_answer(completion: Result<(), PublishNoticeError>) -> BrokerAnswer {
        let Err(error) = completion else {
            return Ok(BrokerVerdict::Confirmed);
        };
        let reason = notice_reason_byte(&error);
        let outcome = if let Some(reason) = reason {
            MQTT_EMITTER_REASON_CODES
                .outcome_of(ExternalResponseCode::Number(reason.into()))
                .unwrap_or(ConnectorOutcome::Transient)
        } else {
            ConnectorOutcome::Transient
        };
        let external_code = match reason {
            Some(reason) => ExternalErrorCode::new(reason.to_string()),
            None => None,
        };
        let connector = ConnectorKind::Mqtt.keyword();
        let context = match outcome {
            ConnectorOutcome::RecordRejection => {
                return Ok(BrokerVerdict::Rejected {
                    message: format!("{error:#}"),
                    external_code,
                });
            }
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured { connector },
            ConnectorOutcome::Transient => EmitterWriteError::Publish { connector },
        };
        let description = format!("{connector} publish failed: {error}");
        let mut failure = Report::new(error).change_context(context);
        if let Some(code) = external_code {
            failure = failure.attach(code);
        }
        Err(failure.attach_printable(description))
    }

    /// Waits for the end of the handshake `notice` tracks and reads the broker's answer from it.
    async fn await_answer(notice: PublishNotice) -> BrokerAnswer {
        let completion = notice.wait_completion_async().await;
        Self::broker_answer(completion)
    }

    /// The failure that ends a publish whose record the client refused to take for a reason that
    /// is not the record's own, such as a full request queue.
    fn refused_hand_over(error: MqttClientError) -> Report<EmitterWriteError> {
        let connector = ConnectorKind::Mqtt.keyword();
        let description = format!("{connector} client refused the record: {error}");
        Report::new(error)
            .change_context(EmitterWriteError::Publish { connector })
            .attach_printable(description)
    }

    /// Publishes `records` at QoS 0, where the client taking a record delivers it, and keeps the
    /// flush of every record the client took until the client sends it.
    async fn publish_at_most_once(
        &mut self,
        records: Vec<EmitterRecord>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        self.unsent.drop_settled();
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        for mut record in records {
            nervix_primitives::task::consume_budget().await;
            let record_id = record.id;
            let occurred_at = record.occurred_at;
            // The client would fail its connection on a packet the broker refuses to receive, so
            // a record whose packet cannot be sent is rejected before it is handed over.
            let options = match self.prepare_options(&mut record) {
                Ok(options) => options,
                Err(error) => {
                    outcome.reject(MqttRecordError::rejected(&error, record_id, occurred_at));
                    continue;
                }
            };
            let handed_over =
                self.client
                    .try_publish_tracked(self.topic.as_str(), record.payload, options);
            match handed_over {
                Ok(notice) => {
                    self.unsent.hold(Box::pin(notice.wait_completion_async()));
                    outcome.deliver(record_id);
                }
                Err(error) if Self::is_record_client_rejection(&error) => {
                    outcome.reject(Self::client_rejection(&error, record_id, occurred_at));
                }
                Err(error) => {
                    outcome.fail(Self::refused_hand_over(error));
                    return outcome;
                }
            }
        }
        outcome
    }

    /// Publishes `records` at QoS 1 or 2 and awaits the broker's answers through the confirmation
    /// window `settings` declare.
    ///
    /// Every way the publish can fail ends it through the window, which first settles each answer
    /// the broker already gave, so the host's retry never resends a record the broker confirmed.
    async fn publish_confirmed(
        &mut self,
        records: Vec<EmitterRecord>,
        settings: AckConfirmation,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let mut window: ConfirmationWindow<MqttAnswer> =
            ConfirmationWindow::new(ConnectorKind::Mqtt.keyword(), settings, records.len());
        for mut record in records {
            nervix_primitives::task::consume_budget().await;
            let record_id = record.id;
            let occurred_at = record.occurred_at;
            // The client would fail its connection on a packet the broker refuses to receive, so
            // a record whose packet cannot be sent is rejected before it is handed over.
            let options = match self.prepare_options(&mut record) {
                Ok(options) => options,
                Err(error) => {
                    window.reject(MqttRecordError::rejected(&error, record_id, occurred_at));
                    continue;
                }
            };
            let handed_over =
                self.client
                    .try_publish_tracked(self.topic.as_str(), record.payload, options);
            let notice = match handed_over {
                Ok(notice) => notice,
                Err(error) if Self::is_record_client_rejection(&error) => {
                    window.reject(Self::client_rejection(&error, record_id, occurred_at));
                    continue;
                }
                Err(error) => return window.fail(Self::refused_hand_over(error)),
            };
            let answer: MqttAnswer = Box::pin(Self::await_answer(notice));
            if let Err(failure) = window.admit(record_id, occurred_at, answer).await {
                return window.fail(failure);
            }
        }
        window.finish().await
    }

    fn topic_validation_error(error: InvalidTopic) -> Report<EmitterOpenError> {
        // The emitter host takes its displayed description from the printable attachment.
        Report::new(error.clone())
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: ConnectorKind::Mqtt.keyword(),
            })
            .attach_printable(error)
    }
}

impl MqttTopicEmitter {
    fn end_event_loop(&self) {
        self.eventloop_shutdown.send_if_modified(|stopped| {
            if *stopped {
                return false;
            }
            *stopped = true;
            true
        });
    }
}

impl Drop for MqttTopicEmitter {
    fn drop(&mut self) {
        self.end_event_loop();
    }
}

impl MqttTopicEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Mqtt(nervix_models::MqttEmitterEntity::Topic);
}

#[async_trait]
impl EmitterLifecycle for MqttTopicEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    fn needs_resume(&mut self) -> bool {
        self.eventloop.is_some()
    }

    fn resume(
        &mut self,
    ) -> nervix_connector::EmitterLifecycleStep<'_, nervix_connector::EmitterResume> {
        if let Some(eventloop) = self.eventloop.take() {
            eventloop.start();
        }
        nervix_connector::EmitterLifecycleStep::ready(Ok(nervix_connector::EmitterResume::Ready))
    }

    fn close(&mut self) -> nervix_connector::EmitterLifecycleStep<'_, ()> {
        self.end_event_loop();
        self.eventloop = None;
        nervix_connector::EmitterLifecycleStep::ready(Ok(()))
    }

    /// A QoS 0 publish is delivered once the client takes it, and the event loop sends it later,
    /// so the client can still hold delivered publishes, which the finish waits for the event loop
    /// to send. A QoS 1 or 2 publish is delivered only once the broker answered for it.
    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        match self.mode {
            MqttPublishingMode::Qos0 => self.unsent.finish(deadline).await,
            MqttPublishingMode::Qos1(_) | MqttPublishingMode::Qos2(_) => {
                Ok(EmitterFinish::NothingHeld)
            }
        }
    }
}

#[async_trait]
impl RecordEmitter for MqttTopicEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        match self.mode {
            MqttPublishingMode::Qos0 => self.publish_at_most_once(records).await,
            MqttPublishingMode::Qos1(settings) | MqttPublishingMode::Qos2(settings) => {
                self.publish_confirmed(records, settings).await
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use error_stack::{AttachmentKind, FrameKind};
    use nervix_connector::{ConfirmationWindowError, HostServiceError, PerRecordOutcomeParts};
    use nervix_connector_fake::FakeEmitterHost;
    use nervix_models::{DomainName, EmitterName, MQTT_MAXIMUM_PACKET_BYTES, RejectedErrorClass};

    use super::*;
    use crate::topic::{scripted_broker::ScriptedBroker, test_fixtures::DnsFixture};

    #[test]
    fn a_completed_handshake_confirms_the_record() {
        let verdict = MqttTopicEmitter::broker_answer(Ok(()))
            .expect("a completed handshake is the broker's verdict on the record");

        assert_eq!(verdict, BrokerVerdict::Confirmed);
    }

    /// A packet larger than the broker or the protocol takes is over the destination's limit, and
    /// a property MQTT cannot carry is a value it cannot hold. Neither reached a broker, so
    /// neither carries a code.
    #[test]
    fn a_refusal_before_hand_over_is_over_the_destination_limit_or_a_value_mqtt_cannot_hold() {
        let maximum = NonZeroU32::new(64).expect("64 is positive");
        for (error, class) in [
            (
                MqttRecordError::PacketTooLarge {
                    packet_bytes: 65,
                    maximum,
                },
                RejectedErrorClass::DestinationLimit,
            ),
            (
                MqttRecordError::BeyondProtocol { payload_bytes: 1 },
                RejectedErrorClass::DestinationLimit,
            ),
            (
                MqttRecordError::PropertyLength {
                    field: "content_type",
                    bytes: 65536,
                },
                RejectedErrorClass::Validation,
            ),
            (
                MqttRecordError::PropertyNul {
                    field: "content_type",
                },
                RejectedErrorClass::Validation,
            ),
            (
                MqttRecordError::ResponseTopic,
                RejectedErrorClass::Validation,
            ),
        ] {
            let message = error.to_string();
            let rejection = MqttRecordError::rejected(
                &Report::new(error),
                EmitterRecordId::new(4),
                Timestamp::from_unix_nanos(9),
            );
            assert_eq!(rejection.id, EmitterRecordId::new(4));
            assert_eq!(rejection.error.class, class, "{message}");
            assert_eq!(rejection.error.message, message);
            assert_eq!(rejection.error.external_code, None);
        }
    }

    #[test]
    fn a_reason_code_about_the_record_refuses_it_for_good() {
        // The reason codes the MQTT 5 specification gives these reasons, as error routes read them.
        let refusals = [
            (
                PublishNoticeError::V5PubAck(MqttPubAckReason::TopicNameInvalid),
                "v5 puback returned non-success reason: TopicNameInvalid",
                "144",
            ),
            (
                PublishNoticeError::V5PubAck(MqttPubAckReason::PayloadFormatInvalid),
                "v5 puback returned non-success reason: PayloadFormatInvalid",
                "153",
            ),
            (
                PublishNoticeError::V5PubRec(MqttPubRecReason::TopicNameInvalid),
                "v5 pubrec returned non-success reason: TopicNameInvalid",
                "144",
            ),
            (
                PublishNoticeError::V5PubRec(MqttPubRecReason::PayloadFormatInvalid),
                "v5 pubrec returned non-success reason: PayloadFormatInvalid",
                "153",
            ),
        ];
        for (refusal, message, code) in refusals {
            let verdict = MqttTopicEmitter::broker_answer(Err(refusal))
                .expect("a refusal of the record itself is the broker's verdict on it");

            assert_eq!(
                verdict,
                BrokerVerdict::Rejected {
                    message: message.to_string(),
                    external_code: ExternalErrorCode::new(code),
                }
            );
        }
    }

    #[test]
    fn an_unauthorized_publish_keeps_the_broker_reason_and_record_for_retry() {
        let refusals = [
            PublishNoticeError::V5PubAck(MqttPubAckReason::NotAuthorized),
            PublishNoticeError::V5PubRec(MqttPubRecReason::NotAuthorized),
        ];
        for refusal in refusals {
            let failure = MqttTopicEmitter::broker_answer(Err(refusal.clone()))
                .expect_err("the broker refused the emitter's permissions");

            assert_eq!(
                failure.current_context(),
                &EmitterWriteError::Misconfigured { connector: "MQTT" }
            );
            assert_eq!(failure.downcast_ref::<PublishNoticeError>(), Some(&refusal));
            assert_eq!(
                failure.downcast_ref::<ExternalErrorCode>(),
                ExternalErrorCode::new("135").as_ref()
            );
        }
    }

    #[test]
    fn bolero_mqtt_broker_reasons_keep_the_code_and_outcome() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(8)
            .with_type::<u8>()
            .for_each(|choice| {
                let publish_reasons = [
                    (128, ConnectorOutcome::Transient),
                    (131, ConnectorOutcome::Transient),
                    (135, ConnectorOutcome::Misconfiguration),
                    (144, ConnectorOutcome::RecordRejection),
                    (145, ConnectorOutcome::Transient),
                    (151, ConnectorOutcome::Transient),
                    (153, ConnectorOutcome::RecordRejection),
                ];
                let (code, outcome) = publish_reasons[usize::from(*choice) % publish_reasons.len()];
                let ack = MqttPubAckReason::try_from(code).expect("the MQTT reason is valid");
                let rec = MqttPubRecReason::try_from(code).expect("the MQTT reason is valid");
                assert_broker_reason(PublishNoticeError::V5PubAck(ack), code, outcome);
                assert_broker_reason(PublishNoticeError::V5PubRec(rec), code, outcome);
                assert_broker_reason(
                    PublishNoticeError::V5PubComp(rumqttc::PubCompReason::PacketIdentifierNotFound),
                    146,
                    ConnectorOutcome::Transient,
                );

                let connection_reasons = [
                    (
                        rumqttc::ConnectReturnCode::ProtocolError,
                        ConnectorOutcome::Misconfiguration,
                    ),
                    (
                        rumqttc::ConnectReturnCode::UnsupportedProtocolVersion,
                        ConnectorOutcome::Misconfiguration,
                    ),
                    (
                        rumqttc::ConnectReturnCode::ClientIdentifierNotValid,
                        ConnectorOutcome::Misconfiguration,
                    ),
                    (
                        rumqttc::ConnectReturnCode::BadUserNamePassword,
                        ConnectorOutcome::Misconfiguration,
                    ),
                    (
                        rumqttc::ConnectReturnCode::NotAuthorized,
                        ConnectorOutcome::Misconfiguration,
                    ),
                    (
                        rumqttc::ConnectReturnCode::ServerUnavailable,
                        ConnectorOutcome::Transient,
                    ),
                    (
                        rumqttc::ConnectReturnCode::ServerBusy,
                        ConnectorOutcome::Transient,
                    ),
                    (
                        rumqttc::ConnectReturnCode::Banned,
                        ConnectorOutcome::Misconfiguration,
                    ),
                    (
                        rumqttc::ConnectReturnCode::BadAuthenticationMethod,
                        ConnectorOutcome::Misconfiguration,
                    ),
                    (
                        rumqttc::ConnectReturnCode::QuotaExceeded,
                        ConnectorOutcome::Transient,
                    ),
                    (
                        rumqttc::ConnectReturnCode::ConnectionRateExceeded,
                        ConnectorOutcome::Transient,
                    ),
                    (
                        rumqttc::ConnectReturnCode::UnspecifiedError,
                        ConnectorOutcome::Transient,
                    ),
                ];
                let (reason, outcome) =
                    connection_reasons[usize::from(*choice) % connection_reasons.len()];
                let reply = ConnAck {
                    session_present: false,
                    code: reason,
                    properties: None,
                };
                let mut bytes = bytes::BytesMut::new();
                reply
                    .write(&mut bytes)
                    .expect("the driver writes a valid CONNACK");
                let packet = rumqttc::mqttbytes::v5::Packet::read(&mut bytes, None)
                    .expect("the driver reads its CONNACK");
                let rumqttc::mqttbytes::v5::Packet::ConnAck(decoded) = packet else {
                    panic!("the driver reads the same packet kind");
                };
                assert_eq!(decoded, reply);
                let failure = MqttConnectionError::Driver(
                    rumqttc::ConnectionError::ConnectionRefused(decoded.code),
                );
                assert_eq!(failure.outcome(), outcome);
            });
    }

    fn assert_broker_reason(error: PublishNoticeError, byte: u8, outcome: ConnectorOutcome) {
        let code = ExternalErrorCode::new(byte.to_string()).expect("the code is decimal");
        assert_eq!(notice_reason_byte(&error), Some(byte));
        match MqttTopicEmitter::broker_answer(Err(error.clone())) {
            Ok(BrokerVerdict::Rejected {
                message,
                external_code,
            }) => {
                assert_eq!(outcome, ConnectorOutcome::RecordRejection);
                assert_eq!(message, format!("{error:#}"));
                assert_eq!(external_code, Some(code));
            }
            Err(failure) => {
                assert_eq!(failure.current_context().outcome(), outcome);
                assert_eq!(failure.downcast_ref::<PublishNoticeError>(), Some(&error));
                assert_eq!(failure.downcast_ref::<ExternalErrorCode>(), Some(&code));
            }
            verdict => panic!("a refusal cannot confirm a publish: {verdict:?}"),
        }
    }

    pub(super) fn topic(name: &str) -> MqttTopicName {
        MqttTopicName::parse(name).expect("the test topic is a valid topic name")
    }

    pub(super) fn confirmed() -> AckConfirmation {
        AckConfirmation {
            max_in_flight: NonZeroUsize::MIN,
            timeout: Duration::from_secs(1),
        }
    }

    /// The size of the packet the client itself encodes for `payload_bytes` on `topic`, with the
    /// packet identifier it assigns to QoS 1 and 2 publishes.
    fn encoded_packet_bytes(topic: &str, qos: rumqttc::QoS, payload_bytes: usize) -> usize {
        let mut publish = rumqttc::Publish::new(topic, qos, vec![0_u8; payload_bytes], None);
        if qos != rumqttc::QoS::AtMostOnce {
            publish.pkid = 1;
        }
        publish.size()
    }

    #[test]
    fn packet_size_matches_what_the_client_writes_across_remaining_length_widths() {
        let cases = [
            (MqttPublishingMode::Qos0, rumqttc::QoS::AtMostOnce),
            (
                MqttPublishingMode::Qos1(confirmed()),
                rumqttc::QoS::AtLeastOnce,
            ),
            (
                MqttPublishingMode::Qos2(confirmed()),
                rumqttc::QoS::ExactlyOnce,
            ),
        ];
        for (mode, qos) in cases {
            let framing = MqttPublishFraming::new(&topic("batched_out"), mode);
            for payload_bytes in [0, 1, 100, 127, 128, 16_000, 16_383, 16_384, 2_097_000] {
                let packet_bytes = framing
                    .packet_bytes(payload_bytes, 0)
                    .expect("every tested payload fits an MQTT packet");
                assert_eq!(
                    packet_bytes,
                    encoded_packet_bytes("batched_out", qos, payload_bytes),
                    "{mode:?} with a {payload_bytes}-byte payload"
                );
            }
        }
    }

    #[test]
    fn a_payload_past_the_largest_remaining_length_has_no_packet() {
        let framing = MqttPublishFraming::new(&topic("t"), MqttPublishingMode::Qos0);
        let largest_remaining: usize = MQTT_MAX_REMAINING_LENGTH.arch_into();
        // Two topic-length bytes, one topic byte and one property-length byte precede the payload.
        let largest_payload = largest_remaining - 4;

        let largest_packet = framing
            .packet_bytes(largest_payload, 0)
            .expect("the largest remaining length is still a packet");
        // The framing measures the vocabulary's largest packet for the largest Remaining Length.
        let largest_packet: u64 = largest_packet.arch_into();
        assert_eq!(largest_packet, MQTT_MAXIMUM_PACKET_BYTES);
        for payload_bytes in [largest_payload + 1, usize::MAX] {
            let error = framing
                .packet_bytes(payload_bytes, 0)
                .expect_err("a payload past the largest remaining length has no packet");
            assert_eq!(
                error.current_context(),
                &MqttRecordError::BeyondProtocol { payload_bytes }
            );
        }
    }

    fn connack(max_packet_size: Option<u32>) -> ConnAck {
        let properties = rumqttc::ConnAckProperties {
            session_expiry_interval: None,
            receive_max: None,
            max_qos: None,
            retain_available: None,
            max_packet_size,
            assigned_client_identifier: None,
            topic_alias_max: None,
            reason_string: None,
            user_properties: Vec::new(),
            wildcard_subscription_available: None,
            subscription_identifiers_available: None,
            shared_subscription_available: None,
            server_keep_alive: None,
            response_information: None,
            server_reference: None,
            authentication_method: None,
            authentication_data: None,
        };
        ConnAck {
            session_present: false,
            code: rumqttc::ConnectReturnCode::Success,
            properties: Some(properties),
        }
    }

    #[test]
    fn the_latest_connack_decides_which_packets_the_broker_receives() {
        let limit = MqttBrokerPacketLimit::default();
        assert!(
            limit.admit(usize::MAX).is_ok(),
            "no CONNACK declared a limit yet"
        );

        limit.declare(&connack(Some(1_048_576)));
        assert!(limit.admit(1_048_576).is_ok());
        let refused = limit
            .admit(1_048_577)
            .expect_err("a packet past the declared maximum is refused");
        assert_eq!(
            refused.current_context(),
            &MqttRecordError::PacketTooLarge {
                packet_bytes: 1_048_577,
                maximum: NonZeroU32::new(1_048_576).expect("the test maximum is positive"),
            }
        );

        // A reconnect to a broker that declares no maximum withdraws the previous one.
        limit.declare(&connack(None));
        assert!(limit.admit(1_048_577).is_ok());
        limit.declare(&ConnAck {
            session_present: true,
            code: rumqttc::ConnectReturnCode::Success,
            properties: None,
        });
        assert_eq!(limit.declared(), None);
    }

    /// The characters a generated topic is drawn from: every character a topic name holds.
    const TOPIC_CHARACTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-_~.";

    /// The Remaining Lengths at which its variable byte integer grows by one byte.
    const REMAINING_LENGTH_WIDTHS: [usize; 3] = [128, 16_384, 2_097_152];

    /// A generated payload length: small, beside a Remaining Length width boundary, or beside the
    /// largest Remaining Length the protocol expresses.
    #[derive(Debug, bolero::TypeGenerator)]
    enum PayloadLength {
        Small(u16),
        NearWidth { width: u8, offset: i8 },
        NearProtocolLimit(i16),
    }

    /// A generated PUBLISH: its topic, quality of service, payload length, and the Maximum Packet
    /// Size the broker's latest CONNACK declared.
    #[derive(Debug, bolero::TypeGenerator)]
    struct PublishCase {
        #[generator(bolero::generator::produce_with::<Vec<u8>>().len(1_usize..=128))]
        topic: Vec<u8>,
        qos: u8,
        payload: PayloadLength,
        broker_maximum: Option<u32>,
        user_property: Option<u16>,
        message_expiry: Option<u32>,
    }

    impl PublishCase {
        fn properties(&self) -> Option<rumqttc::PublishProperties> {
            let user_properties = match self.user_property {
                Some(bytes) => vec![("k".to_owned(), "x".repeat(usize::from(bytes)))],
                None => Vec::new(),
            };
            let properties = rumqttc::PublishProperties {
                user_properties,
                message_expiry_interval: self.message_expiry,
                ..Default::default()
            };
            if properties == rumqttc::PublishProperties::default() {
                None
            } else {
                Some(properties)
            }
        }

        fn property_bytes(&self) -> usize {
            let user_bytes = match self.user_property {
                // Identifier, two string lengths, the one-byte key, then the value.
                Some(bytes) => 6 + usize::from(bytes),
                None => 0,
            };
            let expiry_bytes = if self.message_expiry.is_some() { 5 } else { 0 };
            user_bytes + expiry_bytes
        }

        fn topic(&self) -> String {
            let mut topic = String::with_capacity(self.topic.len());
            for byte in &self.topic {
                let index = usize::from(*byte) % TOPIC_CHARACTERS.len();
                topic.push(char::from(TOPIC_CHARACTERS[index]));
            }
            topic
        }

        fn mode(&self) -> (MqttPublishingMode, rumqttc::QoS) {
            match self.qos % 3 {
                0 => (MqttPublishingMode::Qos0, rumqttc::QoS::AtMostOnce),
                1 => (
                    MqttPublishingMode::Qos1(confirmed()),
                    rumqttc::QoS::AtLeastOnce,
                ),
                _ => (
                    MqttPublishingMode::Qos2(confirmed()),
                    rumqttc::QoS::ExactlyOnce,
                ),
            }
        }

        /// The payload length, placed relative to the Remaining Length that `header` bytes of
        /// variable header leave for it.
        fn payload_bytes(&self, header: usize) -> usize {
            let (target, offset) = match self.payload {
                PayloadLength::Small(bytes) => return usize::from(bytes),
                PayloadLength::NearWidth { width, offset } => {
                    let boundary = REMAINING_LENGTH_WIDTHS[usize::from(width) % 3];
                    (boundary, i64::from(offset))
                }
                PayloadLength::NearProtocolLimit(offset) => {
                    let largest: usize = MQTT_MAX_REMAINING_LENGTH.arch_into();
                    (largest, i64::from(offset))
                }
            };
            let target = i64::try_from(target).assured("the protocol's lengths fit i64");
            let header = i64::try_from(header).assured("a header of a short topic fits i64");
            let payload = (target - header + offset).max(0);
            usize::try_from(payload).assured("the payload length is not negative")
        }
    }

    /// The bytes of a variable byte integer holding `value`: seven value bits a byte.
    fn variable_integer_bytes(value: usize) -> usize {
        let mut bytes = 1;
        let mut rest = value >> 7;
        while rest > 0 {
            bytes += 1;
            rest >>= 7;
        }
        bytes
    }

    /// The size an emitter measures a PUBLISH at is the length of the packet the client writes for it:
    /// the fixed header, a Remaining Length of the variable header and payload, the topic, the
    /// packet identifier QoS 1 and 2 carry, the property length and the payload, across every
    /// Remaining Length width. A payload past the largest Remaining Length has no packet, and the
    /// broker's latest declared maximum admits exactly the packets at most that size.
    #[test]
    fn bolero_measured_packets_are_the_bytes_the_client_writes() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(512)
            .with_type::<PublishCase>()
            .for_each(|case| {
                let name = case.topic();
                let (mode, qos) = case.mode();
                let framing = MqttPublishFraming::new(&topic(&name), mode);
                let identifier = if qos == rumqttc::QoS::AtMostOnce {
                    0
                } else {
                    2
                };
                let base_header = 2 + name.len() + identifier;
                assert_eq!(framing.variable_header_bytes, base_header);
                let property_bytes = case.property_bytes();
                let header = base_header + variable_integer_bytes(property_bytes) + property_bytes;
                let payload_bytes = case.payload_bytes(header);
                let remaining = header + payload_bytes;
                let measured = framing.packet_bytes(payload_bytes, property_bytes);
                let remaining_length: u64 = remaining.arch_into();
                if remaining_length > MQTT_MAX_REMAINING_LENGTH {
                    let Err(error) = measured else {
                        panic!("a remaining length of {remaining} bytes has no packet");
                    };
                    assert_eq!(
                        error.current_context(),
                        &MqttRecordError::BeyondProtocol { payload_bytes }
                    );
                    return;
                }
                let Ok(packet_bytes) = measured else {
                    panic!("a remaining length of {remaining} bytes is a packet");
                };
                assert_eq!(
                    packet_bytes,
                    1 + variable_integer_bytes(remaining) + remaining
                );
                if payload_bytes <= 2_200_000 {
                    let mut publish = rumqttc::Publish::new(
                        name.as_str(),
                        qos,
                        vec![0_u8; payload_bytes],
                        case.properties(),
                    );
                    if qos != rumqttc::QoS::AtMostOnce {
                        publish.pkid = 1;
                    }
                    let mut written = bytes::BytesMut::new();
                    let length = publish
                        .write(&mut written)
                        .assured("the client writes every packet within the protocol's length");
                    assert_eq!(written.len(), length);
                    assert_eq!(packet_bytes, written.len(), "{payload_bytes}-byte payload");
                }

                let limit = MqttBrokerPacketLimit::default();
                limit.declare(&connack(case.broker_maximum));
                let maximum = match case.broker_maximum {
                    Some(maximum) => NonZeroU32::new(maximum),
                    None => None,
                };
                let admitted = limit.admit(packet_bytes);
                match maximum {
                    Some(maximum)
                        if packet_bytes
                            > usize::try_from(maximum.get()).assured("u32 fits usize") =>
                    {
                        let Err(refused) = admitted else {
                            panic!("a {packet_bytes}-byte packet passed a {maximum}-byte maximum");
                        };
                        assert_eq!(
                            refused.current_context(),
                            &MqttRecordError::PacketTooLarge {
                                packet_bytes,
                                maximum,
                            }
                        );
                    }
                    Some(_) | None => assert!(admitted.is_ok()),
                }
            });
    }

    /// A test host for an emitter on a node that resolves through `dns`. A test that only reads
    /// the emitter's publish outcomes takes its handle and leaves what the emitter reports unread;
    /// a test that reads the transient error the emitter records keeps the host.
    fn resolving_node(dns: DnsResolver) -> FakeEmitterHost {
        FakeEmitterHost::default().with_dns(dns)
    }

    /// The configuration of a QoS 0 emitter on `topic` whose client connects to `addr`, retrying
    /// slowly enough that a test never sees a second attempt.
    fn qos0_config(addr: &str, topic_name: &str) -> MqttTopicEmitterConfig {
        let domain = DomainName::parse("test").assured("the fixture domain name is valid");
        let emitter =
            EmitterName::parse("mqtt-emitter").assured("the fixture emitter name is valid");
        MqttTopicEmitterConfig {
            retry_settings: nervix_connector::RetryBackoffSettings::default(),
            config: vec![ClientConfigEntry {
                key: "addr".to_string(),
                value: addr.to_string(),
            }],
            topic: topic(topic_name),
            mode: MqttPublishingMode::Qos0,
            retry_policy: ParsedRetryPolicy {
                backoff: Duration::from_secs(60),
                max_backoff: Duration::from_secs(60),
            },
            default_client_id: MqttDefaultClientId::for_emitter(&domain, &emitter),
        }
    }

    async fn resumed(
        config: MqttTopicEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<MqttTopicEmitter> {
        let mut emitter = MqttTopicEmitter::open(config, host).await?;
        emitter
            .resume()
            .await
            .assured("the prepared event loop starts once");
        Ok(emitter)
    }

    /// A resumed QoS 0 emitter on `topic` whose client connects to `addr` through `dns`.
    async fn qos0_emitter(addr: &str, topic_name: &str, dns: DnsResolver) -> MqttTopicEmitter {
        resumed(qos0_config(addr, topic_name), resolving_node(dns).host())
            .await
            .assured("the test emitter config is valid")
    }

    fn record(index: usize, payload_bytes: usize) -> EmitterRecord {
        EmitterRecord::new(
            EmitterRecordId::new(index),
            None,
            vec![b'x'; payload_bytes],
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        )
    }

    #[nervix_primitives::test]
    async fn emitter_open_keeps_the_plan_until_resume_starts_the_connection() {
        let broker = ScriptedBroker::start().await;
        let dns = DnsFixture::start().await;
        let config = qos0_config(&broker.addr(), "startup");
        let retry = config.retry_policy;
        let mut emitter = MqttTopicEmitter::open(config, resolving_node(dns.dns.clone()).host())
            .await
            .assured("the emitter prepares its connection through the host");
        assert!(emitter.needs_resume());
        let prepared = emitter
            .eventloop
            .as_ref()
            .assured("the prepared driver belongs to the emitter until it resumes");
        assert_eq!(prepared.eventloop.options.client_id(), "test~mqtt-emitter");
        assert_eq!(prepared.retry_policy, retry);

        emitter
            .resume()
            .await
            .assured("resume starts the prepared driver");
        assert!(!emitter.needs_resume());
        let _connection =
            nervix_primitives::time::timeout(Duration::from_secs(30), broker.accept())
                .await
                .assured("the resumed emitter connects to the broker");
        emitter.close().await.assured("the driver can close");
    }

    #[nervix_primitives::test]
    async fn an_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        // Client entries that declare no broker address, which a node with its resolver refuses
        // as an invalid configuration.
        let without_address = || MqttTopicEmitterConfig {
            config: Vec::new(),
            ..qos0_config("mqtt://127.0.0.1:9", "unresolved")
        };
        let fixture = DnsFixture::start().await;
        let resolving = resolving_node(fixture.dns.clone()).host();
        let Err(invalid) = MqttTopicEmitter::open(without_address(), resolving).await else {
            panic!("an emitter whose client declares no broker address has no connection options");
        };
        assert_eq!(
            *invalid.current_context(),
            EmitterOpenError::InvalidConfiguration { connector: "MQTT" }
        );
        assert!(matches!(
            invalid.downcast_ref::<MqttClientOptionsError>(),
            Some(MqttClientOptionsError::Configuration)
        ));

        let unresolving = FakeEmitterHost::default().host();
        let Err(error) = MqttTopicEmitter::open(without_address(), unresolving).await else {
            panic!("an emitter that dials by name needs its node's resolver");
        };

        // The failure is the node's, reported before anything the configuration says, so the host
        // opens the emitter again instead of giving it up.
        assert_eq!(
            *error.current_context(),
            EmitterOpenError::Initialize { connector: "MQTT" }
        );
        assert_eq!(
            error.downcast_ref::<HostServiceError>(),
            Some(&HostServiceError::DnsNotInstalled)
        );
    }

    #[test]
    fn an_invalid_publish_topic_keeps_the_drivers_typed_refusal() {
        let refusal = ValidatedTopic::new("orders/#")
            .expect_err("a publication topic cannot contain wildcards");
        let error = MqttTopicEmitter::topic_validation_error(refusal.clone());

        assert_eq!(
            error.downcast_ref::<rumqttc::InvalidTopic>(),
            Some(&refusal)
        );
        assert_eq!(
            format!("{error:#}"),
            "invalid MQTT emitter configuration: Invalid MQTT topic: 'orders/#'"
        );
        assert_eq!(
            printable_description(&error).as_deref(),
            Some("Invalid MQTT topic: 'orders/#'")
        );
    }

    #[nervix_primitives::test]
    async fn publish_property_bytes_count_against_the_broker_limit_before_queueing() {
        use nervix_connector::{PropertyValue, RecordEnvelope, RecordProperty};
        let fixture = DnsFixture::start().await;
        let mut emitter =
            qos0_emitter("mqtt://127.0.0.1:9", "properties", fixture.dns.clone()).await;
        emitter.broker_limit.declare(&connack(Some(64)));
        let oversized = record(0, 1).with_envelope(RecordEnvelope {
            properties: vec![RecordProperty {
                name: "content_type",
                value: PropertyValue::String("p".repeat(100)),
            }],
            ..RecordEnvelope::default()
        });
        let outcome = emitter
            .publish(vec![oversized, record(1, 2)])
            .await
            .into_parts();
        assert_eq!(outcome.delivered, [EmitterRecordId::new(1)]);
        assert_eq!(outcome.rejected.len(), 1);
        assert_eq!(outcome.rejected[0].id, EmitterRecordId::new(0));
        assert!(outcome.infrastructure_error.is_none());
    }

    #[nervix_primitives::test]
    async fn the_emitter_writes_every_publish_property_and_ordered_user_property() {
        use nervix_connector::{PropertyValue, RecordEnvelope, RecordProperty};
        let fixture = DnsFixture::start().await;
        let broker = ScriptedBroker::start().await;
        let address = broker.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = broker.accept().await;
            let publication = connection.read_publish().await;
            connection.puback(publication.packet_id, 0).await;
            (publication.properties, connection)
        });
        let mut config = qos0_config(&address, "properties");
        config.mode = MqttPublishingMode::Qos1(confirmed());
        let mut emitter = resumed(config, resolving_node(fixture.dns.clone()).host())
            .await
            .assured("the fixture supplies valid connector configuration");
        let mut message = record(0, 1).with_envelope(RecordEnvelope {
            retain: true,
            properties: vec![
                RecordProperty {
                    name: "content_type",
                    value: PropertyValue::String("application/json".to_owned()),
                },
                RecordProperty {
                    name: "message_expiry",
                    value: PropertyValue::U32(600),
                },
                RecordProperty {
                    name: "response_topic",
                    value: PropertyValue::String("responses/Case".to_owned()),
                },
                RecordProperty {
                    name: "correlation_data",
                    value: PropertyValue::Bytes(vec![0, 255, 16]),
                },
            ],
            ..RecordEnvelope::default()
        });
        message.headers = vec![
            ("trace".to_owned(), "first".to_owned()),
            ("trace".to_owned(), "second".to_owned()),
        ];
        let outcome = emitter.publish(vec![message]).await.into_parts();
        assert_eq!(outcome.delivered, [EmitterRecordId::new(0)]);
        assert!(outcome.rejected.is_empty());
        assert!(outcome.infrastructure_error.is_none());
        let (observed, _connection) = script
            .await
            .assured("the scripted broker completed its exchange");
        assert_eq!(
            observed,
            Some(rumqttc::PublishProperties {
                content_type: Some("application/json".to_owned()),
                message_expiry_interval: Some(600),
                response_topic: Some("responses/Case".to_owned()),
                correlation_data: Some(vec![0, 255, 16].into()),
                user_properties: vec![
                    ("trace".to_owned(), "first".to_owned()),
                    ("trace".to_owned(), "second".to_owned())
                ],
                ..rumqttc::PublishProperties::default()
            })
        );
    }

    #[nervix_primitives::test]
    async fn a_record_the_broker_would_refuse_is_rejected_before_the_client_sees_it() {
        // Nothing listens on the discard port, so the client never connects and the accepted
        // record waits in its request queue.
        let fixture = DnsFixture::start().await;
        let mut connector =
            qos0_emitter("mqtt://127.0.0.1:9", "limited", fixture.dns.clone()).await;
        connector.broker_limit.declare(&connack(Some(64)));

        // The topic `limited` takes 12 bytes around a QoS 0 payload: the fixed header byte, one
        // remaining-length byte, the topic with its length prefix, and the property length.
        let outcome = connector
            .publish(vec![record(0, 52), record(1, 53)])
            .await
            .into_parts();

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        let [rejected] = outcome.rejected.as_slice() else {
            panic!(
                "exactly the oversize record is rejected: {:?}",
                outcome.rejected
            );
        };
        assert_eq!(rejected.id, EmitterRecordId::new(1));
        assert_eq!(rejected.error.class, RejectedErrorClass::DestinationLimit);
        assert_eq!(
            rejected.error.message,
            "MQTT PUBLISH packet of 65 bytes exceeds the broker's maximum packet size of 64 bytes"
        );
        assert!(outcome.infrastructure_error.is_none());
    }

    #[nervix_primitives::test]
    async fn the_event_loop_records_the_maximum_packet_size_the_broker_declares() {
        let broker = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port is available");
        let addr = broker
            .local_addr()
            .expect("a bound listener has an address");
        let fixture = DnsFixture::start().await;
        let connector =
            qos0_emitter(&format!("mqtt://{addr}"), "declared", fixture.dns.clone()).await;

        let (mut connection, _) = broker
            .accept()
            .await
            .expect("the emitter's client connects to the test broker");
        let mut connect = [0_u8; 256];
        let read = tokio::io::AsyncReadExt::read(&mut connection, &mut connect)
            .await
            .expect("the client sends its CONNECT packet");
        assert!(read > 0, "the client sends its CONNECT packet");
        // CONNACK: success, no session, and one property, a Maximum Packet Size of 1024 bytes.
        let connack = [0x20, 0x08, 0x00, 0x00, 0x05, 0x27, 0x00, 0x00, 0x04, 0x00];
        tokio::io::AsyncWriteExt::write_all(&mut connection, &connack)
            .await
            .expect("the test broker answers the CONNECT");

        let declared = declared_packet_limit(&connector).await;
        assert_eq!(declared.get(), 1024);
    }

    /// The maximum packet size the broker declared to `emitter`, once its event loop has recorded the
    /// CONNACK that declared it.
    async fn declared_packet_limit(connector: &MqttTopicEmitter) -> NonZeroU32 {
        nervix_primitives::time::timeout(Duration::from_secs(30), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if let Some(maximum) = connector.broker_limit.declared() {
                    return maximum;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the event loop records the CONNACK it received")
    }

    /// The transient error the emitter shows through `host` once its event loop has recorded its
    /// first failed connection, which a check's emitter never clears: its event loop waits out a
    /// minute-long backoff before it connects again.
    async fn first_transient_error(host: &FakeEmitterHost) -> String {
        nervix_primitives::time::timeout(Duration::from_secs(30), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if let Some(reason) = host.observations().transient_error {
                    return reason;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the event loop reports its first failed connection")
    }

    #[nervix_primitives::test]
    async fn the_event_loop_reports_a_broker_name_that_does_not_resolve() {
        let fixture = DnsFixture::start().await;
        fixture.deny("missing.nervix.test");
        let host = resolving_node(fixture.dns.clone());
        let config = qos0_config("mqtt://missing.nervix.test:1883", "unresolved");
        let _emitter = resumed(config, host.host())
            .await
            .assured("the test emitter config is valid");

        let reason = first_transient_error(&host).await;

        assert_eq!(
            reason,
            "MQTT broker name lookup failed: resolving 'missing.nervix.test' failed: the name \
             does not exist"
        );
        assert!(fixture.authority.questions_for("missing.nervix.test") > 0);
    }

    /// The first printable attachment of `failure`, the description an emitter shows in its
    /// error status.
    fn printable_description(failure: &Report<impl error_stack::Context>) -> Option<String> {
        for frame in failure.frames() {
            if let FrameKind::Attachment(AttachmentKind::Printable(attachment)) = frame.kind() {
                return Some(attachment.to_string());
            }
        }
        None
    }

    /// The configuration of a QoS 1 emitter with `confirmation` on `topic` whose client connects to
    /// `addr`, retrying slowly enough that a test never sees a second attempt.
    fn qos1_config(
        addr: &str,
        topic_name: &str,
        confirmation: AckConfirmation,
    ) -> MqttTopicEmitterConfig {
        MqttTopicEmitterConfig {
            retry_settings: nervix_connector::RetryBackoffSettings::default(),
            mode: MqttPublishingMode::Qos1(confirmation),
            ..qos0_config(addr, topic_name)
        }
    }

    fn sorted_delivered(outcome: &PerRecordOutcomeParts<EmitterRecordId>) -> Vec<EmitterRecordId> {
        let mut delivered = outcome.delivered.clone();
        delivered.sort();
        delivered
    }

    #[nervix_primitives::test]
    async fn a_failed_answer_settles_the_answers_the_broker_gave_before_it() {
        let broker = ScriptedBroker::start().await;
        let fixture = DnsFixture::start().await;
        let confirmation = AckConfirmation {
            max_in_flight: NonZeroUsize::new(4).expect("four is non-zero"),
            timeout: Duration::from_secs(30),
        };
        let mut connector = resumed(
            qos1_config(&broker.addr(), "window", confirmation),
            resolving_node(fixture.dns.clone()).host(),
        )
        .await
        .assured("the test emitter config is valid");
        let script = async {
            let mut connection = broker.accept().await;
            let mut publishes = Vec::new();
            for _ in 0..3 {
                publishes.push(connection.read_publish().await);
            }
            // The broker confirms the younger records, then fails the oldest's answer for a reason
            // that is not about the record.
            connection.puback(publishes[1].packet_id, 0x00).await;
            connection.puback(publishes[2].packet_id, 0x00).await;
            connection.puback(publishes[0].packet_id, 0x97).await;
            connection
        };

        let (outcome, _connection) = tokio::join!(
            connector.publish(vec![record(0, 1), record(1, 1), record(2, 1)]),
            script
        );
        let outcome = outcome.into_parts();

        assert_eq!(
            sorted_delivered(&outcome),
            vec![EmitterRecordId::new(1), EmitterRecordId::new(2)],
            "the records the broker confirmed before the failure are delivered"
        );
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .expect("the oldest record's failed answer fails the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish { connector: "MQTT" }
        );
        assert_eq!(
            failure.downcast_ref::<PublishNoticeError>(),
            Some(&PublishNoticeError::V5PubAck(
                MqttPubAckReason::QuotaExceeded
            ))
        );
        assert_eq!(
            printable_description(&failure).as_deref(),
            Some("MQTT publish failed: v5 puback returned non-success reason: QuotaExceeded")
        );
    }

    #[nervix_primitives::test]
    async fn a_confirmed_record_the_broker_would_refuse_is_rejected_before_the_client_sees_it() {
        let broker = ScriptedBroker::start().await;
        let fixture = DnsFixture::start().await;
        let confirmation = AckConfirmation {
            max_in_flight: NonZeroUsize::new(4).expect("four is non-zero"),
            timeout: Duration::from_secs(30),
        };
        let mut connector = resumed(
            qos1_config(&broker.addr(), "limited", confirmation),
            resolving_node(fixture.dns.clone()).host(),
        )
        .await
        .assured("the test emitter config is valid");
        let mut connection = broker.accept_declaring_packet_limit(64).await;
        assert_eq!(declared_packet_limit(&connector).await.get(), 64);
        let script = async {
            let first = connection.read_publish().await;
            let second = connection.read_publish().await;
            connection.puback(first.packet_id, 0x00).await;
            connection.puback(second.packet_id, 0x00).await;
            [first.payload.len(), second.payload.len()]
        };

        // The topic `limited` takes 14 bytes around a QoS 1 payload: the fixed header byte, one
        // remaining-length byte, the topic with its length prefix, the packet identifier, and the
        // property length.
        let (outcome, received) = tokio::join!(
            connector.publish(vec![record(0, 50), record(1, 51), record(2, 50)]),
            script
        );
        let outcome = outcome.into_parts();

        assert_eq!(
            received,
            [50, 50],
            "the broker receives only the records that fit"
        );
        assert_eq!(
            sorted_delivered(&outcome),
            vec![EmitterRecordId::new(0), EmitterRecordId::new(2)]
        );
        let [rejected] = outcome.rejected.as_slice() else {
            panic!(
                "exactly the oversize record is rejected: {:?}",
                outcome.rejected
            );
        };
        assert_eq!(rejected.id, EmitterRecordId::new(1));
        assert_eq!(rejected.error.class, RejectedErrorClass::DestinationLimit);
        assert_eq!(
            rejected.error.message,
            "MQTT PUBLISH packet of 65 bytes exceeds the broker's maximum packet size of 64 bytes"
        );
        assert!(outcome.infrastructure_error.is_none());
    }

    #[nervix_primitives::test]
    async fn a_reason_code_about_one_record_rejects_only_that_record() {
        let broker = ScriptedBroker::start().await;
        let fixture = DnsFixture::start().await;
        let confirmation = AckConfirmation {
            max_in_flight: NonZeroUsize::new(2).expect("two is non-zero"),
            timeout: Duration::from_secs(30),
        };
        let mut connector = resumed(
            qos1_config(&broker.addr(), "window", confirmation),
            resolving_node(fixture.dns.clone()).host(),
        )
        .await
        .assured("the test emitter config is valid");
        let script = async {
            let mut connection = broker.accept().await;
            let refused = connection.read_publish().await;
            let confirmed = connection.read_publish().await;
            assert_eq!(refused.payload, b"x");
            connection.puback(refused.packet_id, 0x90).await;
            connection.puback(confirmed.packet_id, 0x00).await;
            connection
        };

        let (outcome, _connection) =
            tokio::join!(connector.publish(vec![record(0, 1), record(1, 1)]), script);
        let outcome = outcome.into_parts();

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(1)]);
        let [rejected] = outcome.rejected.as_slice() else {
            panic!(
                "exactly the refused record is rejected: {:?}",
                outcome.rejected
            );
        };
        assert_eq!(rejected.id, EmitterRecordId::new(0));
        assert_eq!(
            rejected.error.message,
            "v5 puback returned non-success reason: TopicNameInvalid"
        );
        assert!(outcome.infrastructure_error.is_none());
    }

    #[nervix_primitives::test]
    async fn finishing_a_qos0_emitter_that_published_nothing_has_nothing_to_send() {
        let fixture = DnsFixture::start().await;
        let mut connector = qos0_emitter("mqtt://127.0.0.1:9", "idle", fixture.dns.clone()).await;

        let finished = connector
            .finish(Instant::now())
            .await
            .expect("a QoS 0 emitter that took no record has nothing to send");

        assert_eq!(finished, EmitterFinish::NothingHeld);
    }

    #[nervix_primitives::test]
    async fn finishing_a_qos0_emitter_sends_the_publish_its_client_still_holds() {
        // The scripted broker reads the client's CONNECT and holds its answer, so the client takes
        // the record but cannot send it until the broker answers.
        let broker = ScriptedBroker::start().await;
        let fixture = DnsFixture::start().await;
        let mut connector = qos0_emitter(&broker.addr(), "held", fixture.dns.clone()).await;
        let mut connection = broker.accept_without_reply().await;
        let outcome = connector.publish(vec![record(0, 3)]).await.into_parts();
        assert_eq!(
            outcome.delivered,
            vec![EmitterRecordId::new(0)],
            "a QoS 0 record is delivered once the client takes it"
        );
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(30))
            .assured("thirty seconds after now fits the monotonic clock");
        let answer = async {
            // CONNACK: no session present, success, and an empty property section.
            connection.write(&[0x20, 0x03, 0x00, 0x00, 0x00]).await;
            connection.read_publish_at_most_once().await
        };

        let (finished, payload) = tokio::join!(connector.finish(deadline), answer);

        let finished = finished.expect("the client sends the publish once the broker answers");
        assert_eq!(finished, EmitterFinish::Flushed);
        assert_eq!(
            payload, b"xxx",
            "the broker receives the publish the client held"
        );
    }

    #[nervix_primitives::test]
    async fn finishing_counts_the_qos0_publish_its_client_still_holds_at_the_deadline() {
        // The scripted broker never answers the client's CONNECT, so the client never sends the
        // record it took.
        let broker = ScriptedBroker::start().await;
        let fixture = DnsFixture::start().await;
        let mut connector = qos0_emitter(&broker.addr(), "unsent", fixture.dns.clone()).await;
        let _connection = broker.accept_without_reply().await;
        let outcome = connector.publish(vec![record(0, 3)]).await.into_parts();
        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(200))
            .assured("two hundred milliseconds after now fits the monotonic clock");

        let finished = connector.finish(deadline).await;

        let error = finished.expect_err("the deadline passes while the client still holds it");
        assert_eq!(
            error.current_context(),
            &EmitterFinishError::Unsent {
                connector: "MQTT",
                records: 1
            }
        );
    }

    #[nervix_primitives::test]
    async fn finishing_a_confirmed_emitter_has_nothing_to_send() {
        let fixture = DnsFixture::start().await;
        let confirmation = AckConfirmation {
            max_in_flight: NonZeroUsize::MIN,
            timeout: Duration::from_secs(30),
        };
        let mut connector = resumed(
            qos1_config("mqtt://127.0.0.1:9", "answered", confirmation),
            resolving_node(fixture.dns.clone()).host(),
        )
        .await
        .assured("the test emitter config is valid");

        let finished = connector
            .finish(Instant::now())
            .await
            .expect("a confirmed emitter answers its finish");

        assert_eq!(finished, EmitterFinish::NothingHeld);
    }

    /// A flush the first poll finds pending and the next finds failed, as one whose connection
    /// the event loop loses while a finish waits for it.
    struct FailsOnceWaitedFor {
        polled: bool,
    }

    impl Future for FailsOnceWaitedFor {
        type Output = Result<(), PublishNoticeError>;

        fn poll(
            mut self: Pin<&mut Self>,
            context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            if self.polled {
                return std::task::Poll::Ready(Err(PublishNoticeError::Qos0NotFlushed));
            }
            self.polled = true;
            context.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }

    fn failing_flush() -> MqttFlush {
        Box::pin(FailsOnceWaitedFor { polled: false })
    }

    fn open_flush() -> MqttFlush {
        Box::pin(std::future::pending())
    }

    fn ended_flush(ended: Result<(), PublishNoticeError>) -> MqttFlush {
        Box::pin(std::future::ready(ended))
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_flush_that_fails_while_the_finish_waits_fails_the_finish_with_its_cause() {
        let mut unsent = MqttUnsentPublishes::default();
        unsent.hold(failing_flush());
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(30))
            .assured("thirty seconds after now fits the monotonic clock");

        let finished = unsent.finish(deadline).await;

        let error = finished.expect_err("a flush that failed fails the finish");
        assert_eq!(
            error.current_context(),
            &EmitterFinishError::Flush { connector: "MQTT" }
        );
        assert_eq!(
            error.downcast_ref::<PublishNoticeError>(),
            Some(&PublishNoticeError::Qos0NotFlushed),
            "the driver's cause stays beneath the finish failure"
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_flush_that_ended_before_the_finish_leaves_nothing_held() {
        let mut unsent = MqttUnsentPublishes::default();
        unsent.hold(ended_flush(Ok(())));
        unsent.hold(ended_flush(Err(PublishNoticeError::Qos0NotFlushed)));

        let finished = unsent.finish(Instant::now()).await;

        assert_eq!(
            finished.expect("the client holds no publish once its flushes ended"),
            EmitterFinish::NothingHeld
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn the_deadline_counts_every_open_flush_beside_the_failure_the_finish_saw() {
        let mut unsent = MqttUnsentPublishes::default();
        unsent.hold(failing_flush());
        unsent.hold(open_flush());
        unsent.hold(open_flush());
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(30))
            .assured("thirty seconds after now fits the monotonic clock");

        let finished = unsent.finish(deadline).await;

        let error = finished.expect_err("open flushes at the deadline fail the finish");
        assert_eq!(
            error.current_context(),
            &EmitterFinishError::Unsent {
                connector: "MQTT",
                records: 2
            }
        );
        assert_eq!(
            error.downcast_ref::<PublishNoticeError>(),
            Some(&PublishNoticeError::Qos0NotFlushed),
            "the failure the finish saw stays beneath the count"
        );
        assert_eq!(
            unsent.flushes.len(),
            2,
            "a later finish still answers for the open flushes"
        );
    }

    #[nervix_primitives::test]
    async fn a_record_the_client_cannot_queue_fails_the_publish() {
        // Nothing listens on the discard port. Once the client's first connection has failed, its
        // event loop waits out the minute-long backoff without reading its request queue, which
        // holds one request.
        let fixture = DnsFixture::start().await;
        let host = resolving_node(fixture.dns.clone());
        let timeout = Duration::from_millis(50);
        let confirmation = AckConfirmation {
            max_in_flight: NonZeroUsize::MIN,
            timeout,
        };
        let mut connector = resumed(
            qos1_config("mqtt://127.0.0.1:9", "unreachable", confirmation),
            host.host(),
        )
        .await
        .assured("the test emitter config is valid");
        first_transient_error(&host).await;

        let unanswered = connector.publish(vec![record(0, 1)]).await.into_parts();
        let failure = unanswered
            .infrastructure_error
            .expect("an answer that never comes fails the publish");
        assert_eq!(
            failure.downcast_ref::<ConfirmationWindowError>(),
            Some(&ConfirmationWindowError::AnswerTimedOut { timeout })
        );
        assert_eq!(
            printable_description(&failure).as_deref(),
            Some("the broker did not answer within ACK TIMEOUT 50ms")
        );
        assert!(unanswered.delivered.is_empty());

        // The record the failed publish handed over still fills the queue.
        let refused = connector.publish(vec![record(0, 1)]).await.into_parts();
        let failure = refused
            .infrastructure_error
            .expect("a record the client cannot queue fails the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish { connector: "MQTT" }
        );
        assert!(
            matches!(
                failure.downcast_ref::<MqttClientError>(),
                Some(MqttClientError::RequestChannelFull(_))
            ),
            "the client's typed refusal stays beneath the failure: {failure:?}"
        );
        assert_eq!(
            printable_description(&failure).as_deref(),
            Some("MQTT client refused the record: Request channel is full")
        );
        assert!(refused.delivered.is_empty());
        assert!(refused.rejected.is_empty());
    }

    #[nervix_primitives::test]
    async fn a_qos0_record_the_client_cannot_queue_fails_the_publish() {
        // As above: the event loop no longer reads its one-request queue after its first failed
        // connection, so the client takes the first record and refuses the second.
        let fixture = DnsFixture::start().await;
        let host = resolving_node(fixture.dns.clone());
        let mut connector = resumed(
            qos0_config("mqtt://127.0.0.1:9", "unreachable"),
            host.host(),
        )
        .await
        .assured("the test emitter config is valid");
        first_transient_error(&host).await;

        let outcome = connector
            .publish(vec![record(0, 1), record(1, 1)])
            .await
            .into_parts();

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .expect("a record the client cannot queue fails the publish");
        assert!(matches!(
            failure.downcast_ref::<MqttClientError>(),
            Some(MqttClientError::RequestChannelFull(_))
        ));
        assert_eq!(
            printable_description(&failure).as_deref(),
            Some("MQTT client refused the record: Request channel is full")
        );
    }

    #[test]
    fn any_other_ending_leaves_the_record_unknown_and_keeps_its_cause() {
        // A reason code the broker answered stays with the failure as the code a record the
        // emitter gives up on reports; an ending of the client's own has none.
        let endings = [
            (
                PublishNoticeError::V5PubAck(MqttPubAckReason::QuotaExceeded),
                "MQTT publish failed: v5 puback returned non-success reason: QuotaExceeded",
                Some("151"),
            ),
            (
                PublishNoticeError::V5PubAck(MqttPubAckReason::UnspecifiedError),
                "MQTT publish failed: v5 puback returned non-success reason: UnspecifiedError",
                Some("128"),
            ),
            (
                PublishNoticeError::V5PubRec(MqttPubRecReason::QuotaExceeded),
                "MQTT publish failed: v5 pubrec returned non-success reason: QuotaExceeded",
                Some("151"),
            ),
            (
                PublishNoticeError::V5PubComp(rumqttc::PubCompReason::PacketIdentifierNotFound),
                "MQTT publish failed: v5 pubcomp returned non-success reason: \
                 PacketIdentifierNotFound",
                Some("146"),
            ),
            (
                PublishNoticeError::SessionReset,
                "MQTT publish failed: message dropped due to session reset",
                None,
            ),
            (
                PublishNoticeError::Recv,
                "MQTT publish failed: event loop dropped notice sender",
                None,
            ),
        ];
        for (ending, description, code) in endings {
            let failure = MqttTopicEmitter::broker_answer(Err(ending.clone()))
                .expect_err("an ending that is not about the record leaves its outcome unknown");

            assert_eq!(
                failure.current_context(),
                &EmitterWriteError::Publish { connector: "MQTT" }
            );
            assert_eq!(failure.downcast_ref::<PublishNoticeError>(), Some(&ending));
            assert_eq!(
                printable_description(&failure).as_deref(),
                Some(description)
            );
            let expected = code.and_then(ExternalErrorCode::new);
            assert_eq!(
                failure.downcast_ref::<ExternalErrorCode>(),
                expected.as_ref()
            );
        }
    }

    #[test]
    fn only_an_invalid_request_is_the_records_own_refusal() {
        let publish = || {
            rumqttc::Request::Publish(rumqttc::Publish::new(
                "refused",
                rumqttc::QoS::AtLeastOnce,
                Vec::new(),
                None,
            ))
        };
        assert!(MqttTopicEmitter::is_record_client_rejection(
            &MqttClientError::InvalidRequest(Box::new(publish()))
        ));
        let refusals = [
            (
                MqttClientError::RequestChannelFull(Box::new(publish())),
                "MQTT client refused the record: Request channel is full",
            ),
            (
                MqttClientError::RequestChannelDisconnected(Box::new(publish())),
                "MQTT client refused the record: Request channel is disconnected",
            ),
            (
                MqttClientError::TrackingUnavailable,
                "MQTT client refused the record: Tracked request API is unavailable for this \
                 client instance",
            ),
        ];
        for (refusal, description) in refusals {
            assert!(!MqttTopicEmitter::is_record_client_rejection(&refusal));
            let failure = MqttTopicEmitter::refused_hand_over(refusal);
            assert_eq!(
                failure.current_context(),
                &EmitterWriteError::Publish { connector: "MQTT" }
            );
            assert!(failure.downcast_ref::<MqttClientError>().is_some());
            assert_eq!(
                printable_description(&failure).as_deref(),
                Some(description)
            );
        }
    }
}
