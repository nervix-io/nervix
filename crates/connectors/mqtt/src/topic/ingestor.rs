//! MQTT ingestor transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The MQTT client and event loop each ingestor instance subscribes through. `open`
//!   takes the prepared connector plan, host handle and instance index. `resume` connects that
//!   instance to the broker and starts its subscription driver. The connector owns the session and
//!   quality-of-service settings, the Maximum Packet Size and the Receive Maximum every
//!   connection advertises, the node's read-ahead headroom that widens it and sizes the read-ahead,
//!   and local admission of publishes within the client's bound, the shared
//!   subscription every instance joins with Retain As Published, the client identity each instance
//!   connects with and the conflict among identities its instances render alike, the batches a read
//!   gathers from its connection's read-ahead and how a read ends when the host cancels it, manual
//!   acknowledgement of publishes and its confirmation once written, the local replay of publishes
//!   the host rejected, retirement of obsolete broker sessions, the retirement an instance owes a
//!   session its preceding input left with another subscription before it first connects, and
//!   ownership of pending SUBACK across cancellation of the host's wait.
//! - **Depends on.** The connector contract and the host handle through which an instance takes
//!   the node DNS resolver and its unit's read-ahead overflow report, the crate's connection
//!   options and its broker connection through that resolver, the driver task that keeps each
//!   connection's event loop polled, the vocabulary's typed client configuration, `error-stack`,
//!   Tokio and `rumqttc`.
//! - **Must not know.** Host intake flush policy, runtime collectors, relays, branches, schedules,
//!   registry state, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        executor,
        metrics,
        session_retirement,
        reason = "the MQTT topic ingestor dials its broker through its node's resolver, records \
                  the publishes its read-ahead has no room for and records the retirement it owes \
                  the session it resumes, and reports owned read-ahead allocations"
    )
)]

mod delivered_publish;
mod driver;
mod settings;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque, btree_map::Entry},
    future::Future,
    num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize},
    pin::Pin,
    time::Duration,
};

use arch_into::ArchInto as _;
use async_trait::async_trait;
use driver::{MqttConnection, ReadAheadReports, SubscriptionGrant};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, IngestMessageHeaders, IngestMetadataRow, IngestRowHeaders,
    IngestorBatch, IngestorBatchRequest, IngestorConnector, IngestorError, IngestorHost,
    IngestorMessage, IngestorReadCancellation, IngestorResult, IngestorResume, SessionRetirement,
    optional_client_config_value,
};
use nervix_dns::DnsResolver;
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, ExternalOutcomeDeclaration,
    ExternalResponseCode, IngestorDeclaration, MQTT_MAXIMUM_PACKET_BYTES,
    MQTT_SHARED_SUBSCRIPTIONS_UNAVAILABLE, MqttBroker, MqttClientConfig, MqttQos, MqttSession,
};
use nervix_primitives::{
    sync::Arc,
    time::{Instant, timeout, timeout_at},
};
use rumqttc::{
    AckMode, AsyncClient, BrokerSessionResumePolicy, ConnectionError, DisconnectProperties,
    DisconnectReasonCode, Event, EventLoop, Incoming, ManualAck, Outgoing, PubAck, PubRec, Publish,
    QoS, SessionMode, SubAck, SubscribeFilter, SubscribeReasonCode, UnsubAckReason,
};
pub use settings::{MqttReadAheadHeadroom, MqttReadAheadSettings, MqttReadAheadSettingsError};
use thiserror::Error;

use crate::topic::{
    MqttDefaultClientId, client_options::MqttClientOptions, connection::MqttConnectionError,
    reason_byte,
};

/// Admission releases or copies a packet's frame bytes before the client decodes another packet.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "classifying every decoded packet before decoding the next bounds retained raw \
                  frames to one"
    )
)]
const DECODED_PACKET_BATCH: usize = 1;

/// Why an MQTT ingestor could not build its client, subscribe, receive, or acknowledge.
#[derive(Debug, Error)]
pub enum MqttTopicIngestorError {
    /// The refusal of the instance's rendered configuration is beneath: the vocabulary's, or the
    /// connection options' for a TLS file they cannot read.
    #[error("invalid MQTT client configuration")]
    ClientConfig,
    /// The driver's refusal of the completed options is beneath, or the host handle's refusal of
    /// the node resolver a cleanup client dials through.
    #[error("failed to build MQTT client")]
    BuildClient,
    #[error("instance {instance} has no MQTT client configuration")]
    MissingInstance { instance: u64 },
    #[error("failed to connect MQTT ingestor to its broker")]
    Connect,
    #[error("failed to subscribe {connector} ingestor", connector = ConnectorKind::Mqtt)]
    Subscribe,
    #[error("the MQTT broker refused the subscription: {reasons:?}")]
    SubscriptionRefused { reasons: Vec<SubscribeReasonCode> },
    #[error("the MQTT broker does not support shared subscriptions")]
    SharedSubscriptionsNotSupported,
    #[error(
        "the {connector} broker granted QOS {granted} below requested QOS {requested}",
        connector = ConnectorKind::Mqtt,
        granted = granted.level(),
        requested = requested.level()
    )]
    SubscriptionDowngraded {
        requested: MqttQos,
        granted: MqttQos,
    },
    #[error("failed to receive an MQTT message")]
    Receive,
    #[error("the MQTT connection is closed")]
    Disconnected,
    #[error("failed to acknowledge an MQTT message")]
    Acknowledge,
    #[error(
        "the {connector} connection stopped reading with its read-ahead of {publishes} publishes \
         full, so it writes no acknowledgement until the ingestor reads again",
        connector = ConnectorKind::Mqtt
    )]
    ReadAheadFull { publishes: NonZeroUsize },
    #[error(
        "the {connector} connection did not write the acknowledgements within its keep-alive of \
         {keep_alive:?}",
        connector = ConnectorKind::Mqtt
    )]
    AcknowledgementDeadline { keep_alive: Duration },
    #[error("the task driving the {connector} connection failed", connector = ConnectorKind::Mqtt)]
    Driver,
    #[error("MQTT batch timeout exceeds the monotonic clock range")]
    BatchDeadline,
    #[error("failed to unsubscribe the retired {connector} input", connector = ConnectorKind::Mqtt)]
    Unsubscribe,
    #[error("the {connector} broker refused to unsubscribe the retired input: {reasons:?}", connector = ConnectorKind::Mqtt)]
    UnsubscribeRefused { reasons: Vec<UnsubAckReason> },
    #[error("failed to disconnect the retired {connector} session", connector = ConnectorKind::Mqtt)]
    Disconnect,
    #[error("{connector} session cleanup exceeded its connection budget of {budget:?}", connector = ConnectorKind::Mqtt)]
    RetirementDeadline { budget: Duration },
    #[error("failed to retire {connector} ingestor instance {instance}", connector = ConnectorKind::Mqtt)]
    RetireInstance { instance: u64 },
    /// The host's failure to record the retirement is beneath.
    #[error("failed to record that {connector} ingestor instance {instance} retired its broker session", connector = ConnectorKind::Mqtt)]
    RecordRetirement { instance: u64 },
}

type MqttTopicIngestorResult<T> = Result<T, Report<MqttTopicIngestorError>>;

impl MqttTopicIngestorError {
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "the broker's setup answer or capability selects the ingestor's retry class"
        )
    )]
    fn resume_outcome(error: &Report<Self>) -> ConnectorOutcome {
        match error.current_context() {
            Self::SharedSubscriptionsNotSupported => MQTT_SHARED_SUBSCRIPTIONS_UNAVAILABLE.outcome,
            Self::SubscriptionRefused { reasons } => {
                // This instance asks for one filter, which leaves one SUBACK reason.
                let [reason] = reasons.as_slice() else {
                    return ConnectorOutcome::Transient;
                };
                let Some(code) = reason_byte(*reason) else {
                    return ConnectorOutcome::Transient;
                };
                ExternalOutcomeDeclaration::outcome_of(
                    nervix_models::MqttTopicIngestor::EXTERNAL_OUTCOMES,
                    ExternalResponseCode::Number(code.into()),
                )
                .unwrap_or(ConnectorOutcome::Transient)
            }
            _ => match error.downcast_ref::<MqttConnectionError>() {
                Some(connection) => connection.outcome(),
                None => ConnectorOutcome::Transient,
            },
        }
    }

    fn report_resume(error: Report<Self>) -> Report<IngestorError> {
        let connector = ConnectorKind::Mqtt.keyword();
        let context = if Self::resume_outcome(&error) == ConnectorOutcome::Misconfiguration {
            IngestorError::Misconfigured { connector }
        } else {
            IngestorError::Resume { connector }
        };
        error.change_context(context)
    }

    /// The typed cause of a connection the client's event loop ended with `error`.
    fn lost_connection(error: ConnectionError) -> Report<Self> {
        MqttConnectionError::report(error).change_context(Self::Receive)
    }

    /// Whether a read that failed with this error lost its connection.
    fn ends_connection(&self) -> bool {
        matches!(
            self,
            Self::Receive
                | Self::Driver
                | Self::Disconnected
                | Self::Acknowledge
                | Self::ReadAheadFull { .. }
                | Self::AcknowledgementDeadline { .. }
                | Self::SubscriptionRefused { .. }
                | Self::SubscriptionDowngraded { .. }
        )
    }

    /// Whether `suback` grants the one filter a SUBSCRIBE requested at `qos`.
    fn subscription_answer(suback: SubAck, qos: QoS) -> MqttTopicIngestorResult<()> {
        // One SUBSCRIBE requests exactly this one filter.
        let [SubscribeReasonCode::Success(granted)] = suback.return_codes.as_slice() else {
            let answer = format!("{suback:?}");
            return Err(Report::new(Self::SubscriptionRefused {
                reasons: suback.return_codes,
            })
            .attach_printable(answer));
        };
        if *granted >= qos {
            return Ok(());
        }
        Err(Report::new(Self::SubscriptionDowngraded {
            requested: Self::declared_qos(qos),
            granted: Self::declared_qos(*granted),
        }))
    }

    fn declared_qos(qos: QoS) -> MqttQos {
        match qos {
            QoS::AtMostOnce => MqttQos::Qos0,
            QoS::AtLeastOnce => MqttQos::Qos1,
            QoS::ExactlyOnce => MqttQos::Qos2,
        }
    }
}

/// Why the declared client identity cannot serve every instance of an ingestor: the identity it
/// renders for two or more of them is the same.
///
/// An ingestor with this conflict stays declared but never subscribes: each instance reports it as
/// the reason it cannot resume until the declaration changes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MqttClientIdError {
    #[error(
        "MQTT client_id '{client_id}' is shared by {instances} instances; use {{{{instance}}}} in \
         client_id for multi-instance MQTT ingestors"
    )]
    SharedIdentity {
        client_id: String,
        instances: NonZeroU64,
    },
}

/// A broker's session namespace, the broker and whether its connection runs TLS, and the client
/// identity within it.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct MqttSessionIdentity {
    broker: MqttBroker,
    tls: bool,
    client_id: String,
}

/// The validated broker identities of an ingestor plan, with one representative per broker session.
pub struct MqttTopicIngestorSessions<'a> {
    plan: &'a MqttTopicIngestorPlan,
    identities: BTreeMap<MqttSessionIdentity, u64>,
}

impl MqttTopicIngestorSessions<'_> {
    /// The sessions this plan uses that the other plan does not keep with the same subscription.
    /// The instance indices are unique and ordered, including when a conflicting declaration
    /// repeats an explicit client identity.
    pub fn retiring_instances(&self, replacement: Option<&Self>) -> Vec<u64> {
        let retained = match replacement {
            Some(replacement)
                if self.plan.subscribe_filter == replacement.plan.subscribe_filter
                    && self.plan.session == replacement.plan.session
                    && self.plan.qos == replacement.plan.qos =>
            {
                Some(&replacement.identities)
            }
            Some(_) | None => None,
        };
        let mut instances = BTreeSet::new();
        for (identity, instance) in &self.identities {
            if let Some(retained) = retained
                && retained.contains_key(identity)
            {
                continue;
            }
            instances.insert(*instance);
        }
        instances.into_iter().collect()
    }

    /// The instances of this plan whose broker session the other plan never connects: another
    /// broker, transport or client identity. Retiring one of them cannot reach a session of the
    /// other plan.
    pub fn unshared_instances(&self, other: Option<&Self>) -> BTreeSet<u64> {
        let mut instances = BTreeSet::new();
        for (identity, instance) in &self.identities {
            if let Some(other) = other
                && other.identities.contains_key(identity)
            {
                continue;
            }
            instances.insert(*instance);
        }
        instances
    }

    /// The instances of this plan that connect the broker session of one of `other`'s
    /// `instances`.
    pub fn instances_sharing(&self, other: &Self, instances: &BTreeSet<u64>) -> BTreeSet<u64> {
        let mut sharing = BTreeSet::new();
        for (identity, instance) in &other.identities {
            if !instances.contains(instance) {
                continue;
            }
            if let Some(own) = self.identities.get(identity) {
                sharing.insert(*own);
            }
        }
        sharing
    }
}

/// A broker session an instance retires before it first subscribes, because the session may still
/// hold a subscription a preceding input of its ingestor declared.
///
/// The instance takes it from its host once, when it opens. It retires the session, records that
/// through the host before it subscribes, and then owes nothing more: a session it creates later
/// holds at most its own subscription. An instance that stops before the record leaves the
/// retirement owed to the next start, which retires the session again with nothing subscribed.
#[derive(Debug)]
struct MqttSessionRetirement {
    /// Whether the instance has not recorded the retirement yet.
    outstanding: bool,
    owed: SessionRetirement,
}

impl MqttSessionRetirement {
    fn new(owed: SessionRetirement) -> Self {
        Self {
            outstanding: true,
            owed,
        }
    }

    /// Whether the instance must still record the retirement before it subscribes.
    fn is_outstanding(&self) -> bool {
        self.outstanding
    }

    /// Whether the instance must retire the session itself before it records the retirement.
    fn needs_retirement(&self) -> bool {
        self.outstanding && !self.owed.is_retired_by_host()
    }

    /// Records that instance `instance` retired the session, and owes nothing more once the record
    /// is durable.
    async fn record_retired(&mut self, instance: u64) -> MqttTopicIngestorResult<()> {
        self.owed
            .record_retired()
            .await
            .change_context(MqttTopicIngestorError::RecordRetirement { instance })?;
        self.outstanding = false;
        Ok(())
    }
}

/// What one MQTT ingestor subscribes with.
///
/// The node resolver every instance resolves its broker host through when it connects, and the
/// host's report of QoS 0 publishes that do not fit ACK-mode read-ahead, reach each instance
/// through its host handle.
pub struct MqttTopicIngestorSettings {
    /// The client entries every instance connects with, rendered for that instance.
    pub instances: Arc<[Vec<ClientConfigEntry>]>,
    /// The default identity for one instance; multiple instances append their instance index.
    pub default_client_id: MqttDefaultClientId,
    /// The shared subscription group every instance joins, so instances never duplicate messages.
    pub share_group: String,
    pub topic: String,
    pub session: MqttSession,
    pub qos: MqttQos,
    /// How many publishes may wait on their acknowledgements at once, where the ingestor
    /// acknowledges each publish itself once the host accepted it. Absent, the client acknowledges
    /// each publish on receipt.
    pub acknowledgement_window: Option<NonZeroU64>,
    /// The node's read-ahead headroom, which the host resolved once for every MQTT ingestor it
    /// runs.
    pub read_ahead: MqttReadAheadSettings,
}

/// Who acknowledges an ingestor's publishes, how many of them may wait on their acknowledgements,
/// and how many more publishes its connection reads ahead: the node's read-ahead headroom.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IngestorAcknowledgement {
    /// The client acknowledges each publish on receipt, and the connection reads at most
    /// `headroom` publishes ahead of the ingestor before it holds the next one back.
    OnReceipt { headroom: NonZeroUsize },
    /// The ingestor acknowledges each publish once the host accepted it. Every connection
    /// advertises `receive_maximum`, the window and `headroom`, as its Receive Maximum, so the
    /// broker sends no further publish at quality of service 1 or 2 while that many wait on their
    /// acknowledgements. The read-ahead holds `headroom` QoS 0 outcomes beside them.
    Manual {
        receive_maximum: NonZeroU16,
        headroom: NonZeroUsize,
    },
}

impl IngestorAcknowledgement {
    /// The acknowledgement of an ingestor whose publishes may wait on their acknowledgements `window`
    /// at a time, or that acknowledges none itself, with the node's `read_ahead` headroom.
    fn of(window: Option<NonZeroU64>, read_ahead: MqttReadAheadSettings) -> Self {
        let headroom = read_ahead.headroom();
        let Some(window) = window else {
            return Self::OnReceipt { headroom };
        };
        let advertised_headroom: u64 = headroom.get().arch_into();
        // MQTT carries the Receive Maximum as a Two Byte Integer, so a wider one is advertised as
        // the widest one the protocol holds: the broker sends no more unacknowledged publishes.
        let Some(admitted) = window.checked_add(advertised_headroom) else {
            return Self::Manual {
                receive_maximum: NonZeroU16::MAX,
                headroom,
            };
        };
        let receive_maximum = match NonZeroU16::try_from(admitted) {
            Ok(receive_maximum) => receive_maximum,
            Err(_) => NonZeroU16::MAX,
        };
        Self::Manual {
            receive_maximum,
            headroom,
        }
    }

    fn ack_mode(self) -> AckMode {
        match self {
            Self::OnReceipt { .. } => AckMode::Automatic,
            Self::Manual { .. } => AckMode::Manual,
        }
    }

    /// How many requests the client queues for its event loop: the most a connection queues before
    /// its event loop takes them. A subscription, an unsubscription and a disconnection each queue
    /// one and poll until it is written, and an acknowledgement queues one for each publish of its
    /// batch, which holds no more of them than the Receive Maximum admits.
    fn request_capacity(self) -> NonZeroUsize {
        match self {
            Self::OnReceipt { .. } => NonZeroUsize::MIN,
            Self::Manual {
                receive_maximum, ..
            } => NonZeroUsize::from(receive_maximum),
        }
    }

    /// Every acknowledged outcome the Receive Maximum admits, plus separate QoS 0 headroom.
    /// Automatic acknowledgement keeps only the headroom and its existing backpressure.
    fn read_ahead(self) -> NonZeroUsize {
        match self {
            Self::OnReceipt { headroom } => headroom,
            Self::Manual {
                receive_maximum,
                headroom,
            } => NonZeroUsize::from(receive_maximum)
                .checked_add(headroom.get())
                .assured(
                    "the headroom's definition keeps it within the native channel bound beside \
                     MQTT's 65,535 slots",
                ),
        }
    }
}

/// One MQTT ingestor's subscription settings and the client entries of each of its instances.
/// Cloning a plan shares its immutable instance entries, so the units of one ingestor keep the
/// prepared client configurations and their identity validation.
///
/// A plan carries no service of its node. Each instance takes the node resolver it connects
/// through and its executing unit's read-ahead overflow report from its host handle when it
/// opens, and [`MqttTopicIngestorPlan::retire`] takes the resolver from the handle it is given.
#[derive(Clone)]
pub struct MqttTopicIngestorPlan {
    instances: Arc<[Vec<ClientConfigEntry>]>,
    default_client_id: MqttDefaultClientId,
    subscribe_filter: String,
    session: MqttSession,
    qos: QoS,
    acknowledgement: IngestorAcknowledgement,
    client_id_conflict: Option<MqttClientIdError>,
}

/// One instance's client and the event loop that carries its session, before a driver owns the
/// event loop: while the ingestor establishes its subscription, and while retirement releases the
/// session. It keeps the largest complete publish its client configuration admits.
struct UnstartedConnection {
    client: AsyncClient,
    eventloop: EventLoop,
    admission: NonZeroU32,
}

impl UnstartedConnection {
    /// Drives connection setup through CONNACK and returns whether the broker resumed its session.
    async fn connect(&mut self) -> MqttTopicIngestorResult<bool> {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(connack))) => {
                    // Every ingestor uses a shared subscription. An absent capability means that
                    // the broker supports it. A zero means sending SUBSCRIBE would be an error.
                    if let Some(properties) = connack.properties
                        && properties.shared_subscription_available == Some(0)
                    {
                        return Err(Report::new(
                            MqttTopicIngestorError::SharedSubscriptionsNotSupported,
                        ));
                    }
                    return Ok(connack.session_present);
                }
                Ok(Event::Incoming(_) | Event::Outgoing(_) | Event::Auth(_)) => {}
                Err(error) => {
                    return Err(MqttConnectionError::report(error)
                        .change_context(MqttTopicIngestorError::Connect));
                }
            }
        }
    }

    /// Queues the SUBSCRIBE of the one filter for the event loop to send.
    async fn request_subscription(
        &mut self,
        filter: SubscribeFilter,
    ) -> MqttTopicIngestorResult<()> {
        self.client
            .subscribe_many([filter])
            .await
            .change_context(MqttTopicIngestorError::Subscribe)
    }

    /// Sends the one filter and drives its answer through the broker's QoS grant.
    async fn subscribe(
        &mut self,
        filter: SubscribeFilter,
        qos: QoS,
    ) -> MqttTopicIngestorResult<()> {
        self.request_subscription(filter).await?;
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.eventloop.poll().await {
                Ok(Event::Incoming(Incoming::SubAck(suback))) => {
                    return MqttTopicIngestorError::subscription_answer(suback, qos);
                }
                Ok(Event::Incoming(_) | Event::Outgoing(_) | Event::Auth(_)) => {}
                Err(error) => {
                    return Err(MqttConnectionError::report(error)
                        .change_context(MqttTopicIngestorError::Connect));
                }
            }
        }
    }
}

/// One SUBSCRIBE/SUBACK exchange, started only after DNS, transport and CONNACK completed.
/// A caller borrows its wait, preserving the socket and partial parser if that wait is cancelled.
/// No task drives it during suspension, and terminal close drops it. The outer box keeps the
/// connection phase's established size.
struct SubscriptionSetup {
    completion: Pin<Box<dyn Future<Output = MqttTopicIngestorResult<UnstartedConnection>> + Send>>,
}

impl SubscriptionSetup {
    fn new(
        completion: impl Future<Output = MqttTopicIngestorResult<UnstartedConnection>> + Send + 'static,
    ) -> Box<Self> {
        Box::new(Self {
            completion: Box::pin(completion),
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the private future drives only this connection's \
                                   SUBSCRIBE/SUBACK exchange after connection setup completed")
    )]
    async fn wait(&mut self) -> MqttTopicIngestorResult<UnstartedConnection> {
        self.completion.as_mut().await
    }
}

/// The publishes an ingestor instance reads from its broker connection: the read-ahead its
/// connection's driver hands them over through, and a fake connection in the checks of how a read
/// meets the host's cancellation.
///
/// A read stops waiting for the next publish when the host cancels it or its batch timeout
/// passes. The connection keeps every publish it already handed over for its next read.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each steady poll of an ingestor's read takes its publishes through its \
                  connection"
    )
)]
trait PublishRead: Send {
    /// Waits until the connection yields its next publish.
    fn next_publish(
        &mut self,
    ) -> impl Future<Output = MqttTopicIngestorResult<PublishReadOutcome>> + Send;

    /// Takes a following publish, or ends the ordinary prefix before acknowledging a discard.
    fn gather_publish(
        &mut self,
    ) -> impl Future<Output = MqttTopicIngestorResult<GatherPublishOutcome>> + Send;
}

/// An admitted publish or one size rejection whose acknowledgement is already written.
enum PublishReadOutcome {
    Message(Box<Publish>),
    Oversized,
}

/// A following publish, or a boundary whose discard remains in the connection for the next read.
enum GatherPublishOutcome {
    Message(Box<Publish>),
    Boundary,
}

impl MqttTopicIngestorPlan {
    pub fn new(settings: MqttTopicIngestorSettings) -> Self {
        let MqttTopicIngestorSettings {
            instances,
            default_client_id,
            share_group,
            topic,
            session,
            qos,
            acknowledgement_window,
            read_ahead,
        } = settings;
        let client_id_conflict = Self::identity_conflict(&instances);
        Self {
            instances,
            default_client_id,
            subscribe_filter: format!(
                "{}/{share_group}/{topic}",
                nervix_models::MQTT_SHARED_SUBSCRIPTION_LEVEL
            ),
            session,
            qos: match qos {
                MqttQos::Qos0 => QoS::AtMostOnce,
                MqttQos::Qos1 => QoS::AtLeastOnce,
                MqttQos::Qos2 => QoS::ExactlyOnce,
            },
            acknowledgement: IngestorAcknowledgement::of(acknowledgement_window, read_ahead),
            client_id_conflict,
        }
    }

    /// The first identity two or more of `instances` render alike, and how many render it.
    ///
    /// Each instance renders the client's identity template for its own index, so the rendered
    /// identities decide, however the template spells its placeholder. An instance without a
    /// declared identity takes the instance-qualified default, which no other instance shares.
    fn identity_conflict(instances: &[Vec<ClientConfigEntry>]) -> Option<MqttClientIdError> {
        let mut renderings: BTreeMap<&str, NonZeroU64> = BTreeMap::new();
        for instance in instances {
            let Some(client_id) = optional_client_config_value(instance, "client_id") else {
                continue;
            };
            match renderings.entry(client_id) {
                Entry::Vacant(place) => {
                    place.insert(NonZeroU64::MIN);
                }
                Entry::Occupied(mut place) => {
                    let sharing = place
                        .get()
                        .checked_add(1)
                        .assured("an ingestor cannot declare 2^64 instances");
                    place.insert(sharing);
                }
            }
        }
        for (client_id, instances) in renderings {
            if instances > NonZeroU64::MIN {
                return Some(MqttClientIdError::SharedIdentity {
                    client_id: client_id.to_string(),
                    instances,
                });
            }
        }
        None
    }

    /// The unstarted connection of the instance `instance_index`, which resolves its broker host
    /// through `dns`: the node resolver its caller took from a host handle.
    fn client(
        &self,
        instance_index: u64,
        dns: &DnsResolver,
    ) -> MqttTopicIngestorResult<UnstartedConnection> {
        let Some(instance) = self.instances.get(instance_index.arch_into()) else {
            return Err(Report::new(MqttTopicIngestorError::MissingInstance {
                instance: instance_index,
            }));
        };
        let default_client_id = self.default_instance_client_id(instance_index);
        Self::client_from_config(
            instance,
            &default_client_id,
            self.session,
            self.acknowledgement,
            dns.clone(),
        )
    }

    fn default_instance_client_id(&self, instance_index: u64) -> String {
        let base = self.default_client_id.as_str();
        if self.instances.len() == 1 {
            base.to_owned()
        } else {
            format!("{base}~{instance_index}")
        }
    }

    fn session_identity(
        &self,
        instance_index: u64,
    ) -> MqttTopicIngestorResult<MqttSessionIdentity> {
        let Some(instance) = self.instances.get(instance_index.arch_into()) else {
            return Err(Report::new(MqttTopicIngestorError::MissingInstance {
                instance: instance_index,
            }));
        };
        let config = MqttClientConfig::parse(instance)
            .change_context(MqttTopicIngestorError::ClientConfig)?;
        let client_id = match config.client_id() {
            Some(client_id) => client_id.to_owned(),
            None => self.default_instance_client_id(instance_index),
        };
        Ok(MqttSessionIdentity {
            broker: config.broker().clone(),
            tls: config.transport().uses_tls(),
            client_id,
        })
    }

    /// Validates the external identity of every configured instance once before comparing inputs.
    pub fn sessions(
        &self,
    ) -> error_stack::Result<MqttTopicIngestorSessions<'_>, MqttTopicIngestorError> {
        let mut identities = BTreeMap::new();
        for (instance_index, _) in (0_u64..).zip(self.instances.iter()) {
            let identity = self.session_identity(instance_index)?;
            identities.entry(identity).or_insert(instance_index);
        }
        Ok(MqttTopicIngestorSessions {
            plan: self,
            identities,
        })
    }

    /// Releases an instance's broker session when its input retires or its subscription was refused.
    /// A clean connection clears a session left by a stopped or suspended ingestor, without
    /// restoring in-memory protocol state. Its ordinary connection budget bounds the entire cleanup.
    ///
    /// The cleanup connection resolves its broker host through the node resolver `host` hands
    /// over, whether the host retires the session of a stopped input or an instance retires its
    /// own while it resumes. A node without its resolver builds no cleanup client.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "resume retries refused subscription cleanup and teardown releases stopped \
                      input sessions"
        )
    )]
    pub async fn retire(
        &self,
        host: &IngestorHost,
        instance_index: u64,
    ) -> error_stack::Result<(), MqttTopicIngestorError> {
        let retirement = async {
            let dns = host
                .dns()
                .change_context(MqttTopicIngestorError::BuildClient)?;
            let mut connection = self.client(instance_index, &dns)?;
            connection
                .eventloop
                .options
                .set_session_mode(SessionMode::Clean);
            let budget = connection.eventloop.options.connect_timeout();
            match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(budget, self.retire_connection(&mut connection))
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(Report::new(MqttTopicIngestorError::RetirementDeadline {
                    budget,
                })),
            }
        };
        retirement
            .await
            .change_context(MqttTopicIngestorError::RetireInstance {
                instance: instance_index,
            })
    }

    async fn retire_connection(
        &self,
        connection: &mut UnstartedConnection,
    ) -> MqttTopicIngestorResult<()> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = connection.eventloop.poll().await.map_err(|error| {
                MqttConnectionError::report(error).change_context(MqttTopicIngestorError::Connect)
            })?;
            if let Event::Incoming(Incoming::ConnAck(_)) = event {
                break;
            }
        }
        connection
            .client
            .unsubscribe(self.subscribe_filter.as_str())
            .await
            .map_err(|error| {
                Report::new(error).change_context(MqttTopicIngestorError::Unsubscribe)
            })?;
        let unsubscribe = Self::confirm_unsubscribe(connection).await;
        // Even a refused unsubscribe must not keep this session alive. The clean connection's
        // zero expiry already makes dropping it terminal if the peer stops answering.
        connection
            .client
            .disconnect_now_with_properties(
                DisconnectReasonCode::NormalDisconnection,
                DisconnectProperties {
                    session_expiry_interval: Some(0),
                    reason_string: None,
                    user_properties: Vec::new(),
                    server_reference: None,
                },
            )
            .await
            .map_err(|error| {
                Report::new(error).change_context(MqttTopicIngestorError::Disconnect)
            })?;
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = connection.eventloop.poll().await.map_err(|error| {
                MqttConnectionError::report(error)
                    .change_context(MqttTopicIngestorError::Disconnect)
            })?;
            if let Event::Outgoing(Outgoing::Disconnect) = event {
                return unsubscribe;
            }
        }
    }

    async fn confirm_unsubscribe(
        connection: &mut UnstartedConnection,
    ) -> MqttTopicIngestorResult<()> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = connection.eventloop.poll().await.map_err(|error| {
                MqttConnectionError::report(error)
                    .change_context(MqttTopicIngestorError::Unsubscribe)
            })?;
            if let Event::Incoming(Incoming::UnsubAck(answer)) = event {
                if answer.reasons.iter().all(|reason| {
                    matches!(
                        reason,
                        UnsubAckReason::Success | UnsubAckReason::NoSubscriptionExisted
                    )
                }) {
                    return Ok(());
                }
                return Err(Report::new(MqttTopicIngestorError::UnsubscribeRefused {
                    reasons: answer.reasons,
                }));
            }
        }
    }

    /// The unstarted connection one instance's rendered `config` declares: the options it shares
    /// with every emitter, completed with the session, packet bounds, Receive Maximum and
    /// acknowledgement mode the ingestor subscribes with.
    fn client_from_config(
        config: &[ClientConfigEntry],
        default_client_id: &str,
        session: MqttSession,
        acknowledgement: IngestorAcknowledgement,
        dns: DnsResolver,
    ) -> MqttTopicIngestorResult<UnstartedConnection> {
        let mut client = MqttClientOptions::from_config(config, default_client_id)
            .change_context(MqttTopicIngestorError::ClientConfig)?;
        let admission = client.config().max_packet_size();
        let options = client.options_mut();
        options.set_session_mode(match session {
            MqttSession::Clean => SessionMode::Clean,
            MqttSession::Persistent => SessionMode::Persistent,
        });
        // Receive every legal packet so local admission can acknowledge oversized publishes and
        // release their broker inflight slots. Classify one decoded packet before reading another.
        let maximum_packet_size = u32::try_from(MQTT_MAXIMUM_PACKET_BYTES)
            .assured("the vocabulary bounds the declared size by MQTT's Four Byte Integer");
        options.set_max_packet_size(Some(maximum_packet_size));
        options.set_read_batch_size(DECODED_PACKET_BATCH);
        if session == MqttSession::Persistent {
            // Nervix deliberately keeps in-flight messages and ACK state in memory. After an
            // owner change, accept the broker's retained session and let it redeliver pending
            // QoS messages instead of requiring a local rumqttc protocol checkpoint. An ingestor
            // publishes nothing, so its session holds no client packet identifier, and it may
            // subscribe on that session once each start.
            options.set_broker_session_resume_policy(
                BrokerSessionResumePolicy::AllowBrokerOnlySubscriber,
            );
        }
        options.set_ack_mode(acknowledgement.ack_mode());
        if let IngestorAcknowledgement::Manual {
            receive_maximum, ..
        } = acknowledgement
        {
            // The broker sends no further publish that asks for an acknowledgement while this many
            // wait on theirs, so neither the read-ahead nor the client's requests fill with them.
            options.set_receive_maximum(Some(receive_maximum.get()));
        }
        let options = client.dialing_through(dns);
        let (client, eventloop) = AsyncClient::builder(options)
            .capacity(acknowledgement.request_capacity().get())
            .try_build()
            .map_err(|error| {
                Report::new(error).change_context(MqttTopicIngestorError::BuildClient)
            })?;
        Ok(UnstartedConnection {
            client,
            eventloop,
            admission,
        })
    }

    /// The subscription a new session asks for: the instance's shared filter at its quality of
    /// service, with Retain As Published.
    ///
    /// A broker clears RETAIN on what it forwards to a subscription without that option, so
    /// `metadata.retain` could not read what the publisher wrote.
    fn subscription(&self) -> SubscribeFilter {
        let mut subscription = SubscribeFilter::new(self.subscribe_filter.as_str(), self.qos);
        subscription.preserve_retain = true;
        subscription
    }
}

/// The publish one acknowledgement settles, kept whole because a rejected publish is delivered
/// again from here and an acknowledged one is confirmed by its packet identifier.
#[derive(Debug, Clone)]
pub struct MqttTopicIngestorPosition {
    publish: Publish,
}

impl MqttTopicIngestorPosition {
    /// The publish this position settles.
    fn publish(&self) -> &Publish {
        &self.publish
    }
}

/// Prepares an acknowledgement without retaining any topic, payload or properties.
fn acknowledgement(publish: &Publish) -> Option<ManualAck> {
    match publish.qos {
        QoS::AtMostOnce => None,
        QoS::AtLeastOnce => Some(ManualAck::PubAck(PubAck::new(publish.pkid, None))),
        QoS::ExactlyOnce => Some(ManualAck::PubRec(PubRec::new(publish.pkid, None))),
    }
}

/// One received publish, whose packet holds its payload, its metadata and its headers.
pub struct MqttTopicIngestorMessage {
    position: MqttTopicIngestorPosition,
}

impl MqttTopicIngestorMessage {
    fn new(publish: Publish) -> Self {
        Self {
            position: MqttTopicIngestorPosition { publish },
        }
    }
}

impl IngestorMessage for MqttTopicIngestorMessage {
    type Position = MqttTopicIngestorPosition;

    fn payload(&self) -> &[u8] {
        &self.position.publish.payload
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        self
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Borrowed(self),
            position: None,
        }
    }
}

/// How gathering the publishes that follow a batch's first ended, when it did not fail.
enum Gathered {
    /// The batch is full or the following discard ends its ordinary prefix.
    Ready,
    /// The host cancelled the read while it waited for the next publish.
    Cancelled,
}

/// One instance's connection phase. A refused subscription or grant cannot reuse its broker session
/// until cleanup and a replacement connection reach their subscription exchange; dropping a
/// running connection preserves no such debt. Pending SUBACK keeps its exact future across caller
/// cancellation.
enum MqttIngestorConnection {
    Disconnected,
    RetiringSubscription,
    Establishing(Box<SubscriptionSetup>),
    /// A session the broker kept, whose driver keeps every publish it delivers while the
    /// instance's first SUBSCRIBE of this start waits for its answer.
    Confirming(Box<MqttConnection>),
    Running(Box<MqttConnection>),
}

/// One MQTT ingestor instance: its connection, absent while suspended or reconnecting, the
/// publishes the host rejected that it delivers again before reading its connection, and what it
/// took from its host handle when it opened.
pub struct MqttTopicIngestor {
    plan: MqttTopicIngestorPlan,
    instance_index: u64,
    /// The node resolver the instance resolves its broker host through whenever it connects.
    dns: DnsResolver,
    /// The host's read-ahead reports, resolved once for the executing unit.
    read_ahead_reports: ReadAheadReports,
    connection: MqttIngestorConnection,
    /// The retirement the instance owes its broker session before it first subscribes, as its host
    /// handed it when it opened, absent when it owes none.
    retirement: Option<MqttSessionRetirement>,
    /// Whether the broker granted this start's subscription. Until it did, a kept session may hold
    /// none, so a connection that resumes one subscribes.
    subscribed: bool,
    replay: VecDeque<Publish>,
}

impl MqttTopicIngestor {
    /// Hands a subscribed connection to the driver that owns its established session.
    fn install_connection(&mut self, connection: UnstartedConnection) {
        let connection = self.drive(connection, SubscriptionGrant::Held);
        self.connection = MqttIngestorConnection::Running(Box::new(connection));
    }

    /// Starts the driver of `connection`.
    fn drive(&self, connection: UnstartedConnection, grant: SubscriptionGrant) -> MqttConnection {
        let UnstartedConnection {
            client,
            eventloop,
            admission,
        } = connection;
        // The CONNACK has replaced the client's own keep-alive with the broker's, if it
        // announced one, and a keep-alive of zero is none.
        let keep_alive = eventloop.options.keep_alive();
        let keep_alive = if keep_alive.is_zero() {
            None
        } else {
            Some(keep_alive)
        };
        MqttConnection::start(
            client,
            eventloop,
            self.plan.acknowledgement,
            keep_alive,
            admission,
            self.read_ahead_reports.clone(),
            grant,
        )
    }

    /// Drops the connection, which ends its driver and the broker connection, and with it every
    /// rejected publish, whose packet identifiers belong to the session that ends here. A persistent
    /// session delivers them again on resume.
    fn disconnect(&mut self) {
        match &self.connection {
            MqttIngestorConnection::Running(connection)
            | MqttIngestorConnection::Confirming(connection) => {
                if connection.subscription_granted() {
                    self.subscribed = true;
                }
                self.connection = MqttIngestorConnection::Disconnected;
            }
            MqttIngestorConnection::Disconnected
            | MqttIngestorConnection::RetiringSubscription
            | MqttIngestorConnection::Establishing(_) => {}
        }
        self.replay.clear();
    }

    /// The phase an instance takes when its subscription setup ends without an answer. While the
    /// instance still owes its broker session a first-connection retirement, the session that
    /// setup created may hold no subscription, so the next attempt retires it again instead of
    /// resuming it.
    fn phase_after_lost_setup(&self) -> MqttIngestorConnection {
        if let Some(retirement) = &self.retirement
            && retirement.is_outstanding()
        {
            return MqttIngestorConnection::RetiringSubscription;
        }
        MqttIngestorConnection::Disconnected
    }

    /// Reads one batch from `publishes`: its first publish, and under a batch timeout the
    /// publishes that follow it, until the batch holds `request.max_messages` or the timeout,
    /// counted from the first publish, passes. A discard ends the ordinary prefix before its
    /// acknowledgement starts, preserving MQTT acknowledgement order.
    ///
    /// The read observes the host's cancellation whenever it waits for a publish, so a read the
    /// host cancels ends at once with every publish it gathered, rather than once its batch is
    /// full or its timeout passes.
    async fn read_batch<P: PublishRead>(
        publishes: &mut P,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> MqttTopicIngestorResult<IngestorBatch<MqttTopicIngestorMessage>> {
        let Some(first) = cancellation
            .unless_cancelled(publishes.next_publish())
            .await
        else {
            return Ok(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            });
        };
        let first = match first? {
            PublishReadOutcome::Message(publish) => *publish,
            PublishReadOutcome::Oversized => {
                return Ok(IngestorBatch::Oversized {
                    payloads: NonZeroUsize::MIN,
                });
            }
        };
        let mut messages = Vec::with_capacity(request.max_messages.get());
        messages.push(MqttTopicIngestorMessage::new(first));
        if request.max_messages == NonZeroUsize::MIN {
            return Ok(IngestorBatch::Messages(messages));
        }
        let Some(batch_timeout) = request.batch_timeout else {
            return Ok(IngestorBatch::Messages(messages));
        };
        let Some(deadline) = Instant::now().checked_add(batch_timeout) else {
            return Err(Report::new(MqttTopicIngestorError::BatchDeadline));
        };
        let gathering = Self::gather(publishes, &mut messages, request.max_messages, cancellation);
        let gathered = nervix_primitives::declare_timer!(
            cadence,
            "Batch gather window",
            timeout_at(deadline, gathering)
        )
        .await;
        match gathered {
            Ok(Ok(Gathered::Ready)) => Ok(IngestorBatch::Messages(messages)),
            Ok(Ok(Gathered::Cancelled)) => Ok(IngestorBatch::Interrupted { gathered: messages }),
            Ok(Err(error)) => Err(error),
            // The batch timeout passed: the batch holds every publish it gathered until then.
            Err(_batch_timeout) => Ok(IngestorBatch::Messages(messages)),
        }
    }

    /// Takes the publishes that follow a batch's first into `messages`, until the batch holds
    /// `max_messages` or the host cancels the read while it waits for the next publish.
    async fn gather<P: PublishRead>(
        publishes: &mut P,
        messages: &mut Vec<MqttTopicIngestorMessage>,
        max_messages: NonZeroUsize,
        cancellation: &IngestorReadCancellation,
    ) -> MqttTopicIngestorResult<Gathered> {
        while messages.len() < max_messages.get() {
            nervix_primitives::task::consume_budget().await;
            let Some(next) = cancellation
                .unless_cancelled(publishes.gather_publish())
                .await
            else {
                return Ok(Gathered::Cancelled);
            };
            match next? {
                GatherPublishOutcome::Message(publish) => {
                    messages.push(MqttTopicIngestorMessage::new(*publish))
                }
                GatherPublishOutcome::Boundary => return Ok(Gathered::Ready),
            }
        }
        Ok(Gathered::Ready)
    }

    fn replayed_batch(
        &mut self,
        max_messages: NonZeroUsize,
    ) -> Option<Vec<MqttTopicIngestorMessage>> {
        let first = self.replay.pop_front()?;
        let mut messages = Vec::with_capacity(max_messages.get());
        messages.push(MqttTopicIngestorMessage::new(first));
        while messages.len() < max_messages.get() {
            let Some(publish) = self.replay.pop_front() else {
                break;
            };
            messages.push(MqttTopicIngestorMessage::new(publish));
        }
        Some(messages)
    }
}

#[async_trait]
impl IngestorConnector for MqttTopicIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Mqtt(nervix_models::MqttIngestorEntity::Topic);

    type Plan = MqttTopicIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            // The instance takes its unit's overflow report and its node's resolver once, here, and
            // keeps both for every connection it opens. A node without its resolver opens no
            // instance.
            let read_ahead_reports = ReadAheadReports {
                overflow: host.read_ahead_overflow(),
                memory: host.held_buffer_line(),
            };
            let dns = host.dns().change_context(IngestorError::Open {
                connector: ConnectorKind::Mqtt.keyword(),
            })?;
            // A session the preceding input left with another subscription is retired before the
            // first connection, through the phase a refused subscription retires its session in,
            // unless the host retired it already.
            let retirement = host.session_retirement().map(MqttSessionRetirement::new);
            let connection = match &retirement {
                Some(retirement) if retirement.needs_retirement() => {
                    MqttIngestorConnection::RetiringSubscription
                }
                Some(_) | None => MqttIngestorConnection::Disconnected,
            };
            Ok(Self {
                plan,
                instance_index,
                dns,
                read_ahead_reports,
                connection,
                retirement,
                subscribed: false,
                replay: VecDeque::new(),
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        !matches!(self.connection, MqttIngestorConnection::Running(_))
    }

    /// Suspension disconnects an established session and keeps an unobserved subscription grant.
    /// The pending exchange stays unpolled until resume or terminal close.
    async fn suspend(&mut self) -> IngestorResult<()> {
        self.disconnect();
        Ok(())
    }

    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        let connector = ConnectorKind::Mqtt.keyword();
        if let Some(conflict) = self.plan.client_id_conflict.as_ref() {
            return Err(
                Report::new(conflict.clone()).change_context(IngestorError::Resume { connector })
            );
        }
        if let MqttIngestorConnection::Disconnected | MqttIngestorConnection::RetiringSubscription =
            self.connection
        {
            if let MqttIngestorConnection::RetiringSubscription = self.connection {
                self.plan
                    .retire(host, self.instance_index)
                    .await
                    .map_err(MqttTopicIngestorError::report_resume)?;
            }
            // The session is gone and nothing has subscribed since, so the debt is paid. It is
            // recorded before the subscription: a start that came after the record and retired
            // again would discard what the subscription queued. A session this instance creates
            // and leaves empty is subscribed in by the next start.
            if let Some(retirement) = &mut self.retirement
                && retirement.is_outstanding()
            {
                retirement
                    .record_retired(self.instance_index)
                    .await
                    .map_err(MqttTopicIngestorError::report_resume)?;
            }
            let mut connection = self
                .plan
                .client(self.instance_index, &self.dns)
                .change_context(IngestorError::Resume { connector })?;
            let session_present = connection
                .connect()
                .await
                .map_err(MqttTopicIngestorError::report_resume)?;
            if session_present && !self.subscribed {
                // The session may be one an earlier start created and never subscribed in. Its
                // driver owns the connection before the answer, so a publish the session delivers
                // first is kept.
                connection
                    .request_subscription(self.plan.subscription())
                    .await
                    .map_err(MqttTopicIngestorError::report_resume)?;
                let grant = SubscriptionGrant::Requested(self.plan.qos);
                let connection = self.drive(connection, grant);
                self.connection = MqttIngestorConnection::Confirming(Box::new(connection));
            } else if session_present {
                // Broker-only resume keeps its accepted grant and queued QoS publishes, without
                // allocating another outbound packet identifier.
                self.install_connection(connection);
            } else {
                let filter = self.plan.subscription();
                let qos = self.plan.qos;
                self.connection =
                    MqttIngestorConnection::Establishing(SubscriptionSetup::new(async move {
                        connection.subscribe(filter, qos).await?;
                        Ok(connection)
                    }));
            }
        }
        if let MqttIngestorConnection::Establishing(setup) = &mut self.connection {
            let connection = match setup.wait().await {
                Ok(connection) => connection,
                Err(error) => {
                    self.connection = match error.downcast_ref::<MqttTopicIngestorError>() {
                        Some(
                            MqttTopicIngestorError::SubscriptionRefused { .. }
                            | MqttTopicIngestorError::SubscriptionDowngraded { .. },
                        ) => MqttIngestorConnection::RetiringSubscription,
                        _ => self.phase_after_lost_setup(),
                    };
                    return Err(MqttTopicIngestorError::report_resume(error));
                }
            };
            self.subscribed = true;
            self.install_connection(connection);
        }
        if let MqttIngestorConnection::Confirming(connection) = &mut self.connection
            && let Err(error) = connection.subscription_answered().await
        {
            // The kept session may hold publishes queued for this ingestor, so a refusal never
            // discards it: the next attempt asks again.
            self.connection = self.phase_after_lost_setup();
            return Err(MqttTopicIngestorError::report_resume(error));
        }
        let confirmed =
            std::mem::replace(&mut self.connection, MqttIngestorConnection::Disconnected);
        self.connection = match confirmed {
            MqttIngestorConnection::Confirming(connection) => {
                if connection.subscription_granted() {
                    self.subscribed = true;
                }
                MqttIngestorConnection::Running(connection)
            }
            connection => connection,
        };
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.connection = MqttIngestorConnection::Disconnected;
        self.replay.clear();
        Ok(())
    }
}

#[async_trait]
impl BrokerIngestorConnector for MqttTopicIngestor {
    type Message = MqttTopicIngestorMessage;
    type Position = MqttTopicIngestorPosition;

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        if let Some(messages) = self.replayed_batch(request.max_messages) {
            return Ok(IngestorBatch::Messages(messages));
        }
        let MqttIngestorConnection::Running(connection) = &mut self.connection else {
            return Ok(IngestorBatch::ResumeRequired);
        };
        match Self::read_batch(connection.as_mut(), request, cancellation).await {
            Ok(batch) => Ok(batch),
            Err(error) => {
                // A read that loses its connection drops it, and with it every publish the read
                // took, which a persistent session delivers again once the ingestor resumes.
                if error.current_context().ends_connection() {
                    self.disconnect();
                }
                Err(error.change_context(IngestorError::Read {
                    connector: ConnectorKind::Mqtt.keyword(),
                }))
            }
        }
    }

    /// Returns once the client's event loop has written every `PUBACK` the positions ask for to the
    /// connection. The broker answers none, so nothing more can be confirmed.
    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let IngestorAcknowledgement::Manual { .. } = self.plan.acknowledgement else {
            return Ok(());
        };
        let context = IngestorError::Acknowledge {
            connector: ConnectorKind::Mqtt.keyword(),
        };
        let MqttIngestorConnection::Running(connection) = &mut self.connection else {
            return Err(Report::new(MqttTopicIngestorError::Disconnected).change_context(context));
        };
        let Err(error) = connection.acknowledge(positions).await else {
            return Ok(());
        };
        // An acknowledgement left unwritten waits where nothing writes it, so the connection is
        // dropped with it: the broker delivers again what it never saw acknowledged once the
        // ingestor resumes, and a later acknowledgement can never repeat one written late.
        self.disconnect();
        Err(error.change_context(context))
    }

    /// The broker delivers a QoS 1 publish again only when the session reconnects, so a rejected
    /// publish is delivered again from here, ahead of anything the broker sends next.
    ///
    /// A publish whose connection ended belongs to a session the broker delivers again once the
    /// ingestor resumes, and no other connection can reject it, so its rejection fails.
    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let ended = match &self.connection {
            MqttIngestorConnection::Running(connection) => connection.has_ended(),
            MqttIngestorConnection::Disconnected
            | MqttIngestorConnection::RetiringSubscription
            | MqttIngestorConnection::Establishing(_)
            | MqttIngestorConnection::Confirming(_) => true,
        };
        if ended {
            self.disconnect();
            return Err(
                Report::new(MqttTopicIngestorError::Disconnected).change_context(
                    IngestorError::Reject {
                        connector: ConnectorKind::Mqtt.keyword(),
                    },
                ),
            );
        }
        for position in positions.iter().rev() {
            nervix_primitives::task::consume_budget().await;
            self.replay.push_front(position.publish.clone());
        }
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::HostServiceError;
    use nervix_connector_fake::FakeIngestorHost;
    use nervix_dns::{DnsLookupError, DnsLookupFailure};
    use nonzero_ext::nonzero;

    use super::*;
    use crate::topic::test_fixtures::{DnsFixture, ingestor_client_id};

    /// A test host for one ingestor instance on a node whose resolver is `fixture`'s.
    fn resolving_node(fixture: &DnsFixture) -> FakeIngestorHost {
        FakeIngestorHost::default().with_dns(fixture.dns.clone())
    }

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    fn config_with_client_id(client_id: &str) -> Vec<ClientConfigEntry> {
        vec![entry("client_id", client_id)]
    }

    fn retiring_instances(
        plan: &MqttTopicIngestorPlan,
        replacement: Option<&MqttTopicIngestorPlan>,
    ) -> Vec<u64> {
        let sessions = plan
            .sessions()
            .assured("the ingestor fixture has valid session identities");
        let replacement = replacement.map(|replacement| {
            replacement
                .sessions()
                .assured("the replacement fixture has valid session identities")
        });
        sessions.retiring_instances(replacement.as_ref())
    }

    async fn build_client(
        config: &[ClientConfigEntry],
    ) -> MqttTopicIngestorResult<UnstartedConnection> {
        let fixture = DnsFixture::start().await;
        MqttTopicIngestorPlan::client_from_config(
            config,
            "default-client",
            MqttSession::Clean,
            IngestorAcknowledgement::of(None, MqttReadAheadSettings::default()),
            fixture.dns.clone(),
        )
    }

    #[nervix_primitives::test]
    async fn a_rejected_subscribe_request_keeps_the_drivers_typed_refusal() {
        let config = [entry("addr", "mqtt://127.0.0.1:1883")];
        let mut connection = build_client(&config)
            .await
            .expect("the client can open without connecting");
        let filter = SubscribeFilter::new("", QoS::AtLeastOnce);
        let error = connection
            .subscribe(filter, QoS::AtLeastOnce)
            .await
            .expect_err("the driver rejects an empty filter before sending it");

        assert!(matches!(
            error.downcast_ref::<rumqttc::ClientError>(),
            Some(rumqttc::ClientError::InvalidRequest(_))
        ));
        assert_eq!(
            format!("{error:#}"),
            "failed to subscribe MQTT ingestor: Invalid MQTT request"
        );
    }

    async fn build_client_error(
        config: &[ClientConfigEntry],
        expectation: &str,
    ) -> Report<MqttTopicIngestorError> {
        match build_client(config).await {
            Ok(_) => panic!("{expectation}"),
            Err(error) => error,
        }
    }

    /// The settings of one ingestor instance subscribing to `events` through `addr`.
    fn settings(addr: &str, session: MqttSession) -> MqttTopicIngestorSettings {
        MqttTopicIngestorSettings {
            instances: vec![vec![entry("addr", addr)]].into(),
            default_client_id: ingestor_client_id("default", "ingestor"),
            share_group: "default~ingestor".to_string(),
            topic: "events".to_string(),
            session,
            qos: MqttQos::Qos1,
            acknowledgement_window: Some(nonzero!(1u64)),
            read_ahead: MqttReadAheadSettings::default(),
        }
    }

    #[nervix_primitives::test]
    async fn persistent_sessions_allow_broker_only_resume() {
        let config = [
            entry("addr", "mqtt://127.0.0.1:1883"),
            entry("client_id", "persistent-client"),
        ];
        let fixture = DnsFixture::start().await;
        let UnstartedConnection { eventloop, .. } = MqttTopicIngestorPlan::client_from_config(
            &config,
            "fallback",
            MqttSession::Persistent,
            IngestorAcknowledgement::of(Some(nonzero!(1u64)), MqttReadAheadSettings::default()),
            fixture.dns.clone(),
        )
        .expect("persistent MQTT client must be valid");

        assert_eq!(
            eventloop.options.broker_session_resume_policy(),
            BrokerSessionResumePolicy::AllowBrokerOnlySubscriber
        );
    }

    #[nervix_primitives::test]
    async fn every_connection_receives_protocol_sized_packets_before_ingestor_admission() {
        let config = [entry("addr", "mqtt://127.0.0.1:1883")];
        for session in [MqttSession::Clean, MqttSession::Persistent] {
            nervix_primitives::task::consume_budget().await;
            let fixture = DnsFixture::start().await;
            let UnstartedConnection { eventloop, .. } = MqttTopicIngestorPlan::client_from_config(
                &config,
                "bounded",
                session,
                IngestorAcknowledgement::of(Some(nonzero!(1u64)), MqttReadAheadSettings::default()),
                fixture.dns.clone(),
            )
            .expect("the bounded MQTT client is valid");

            assert_eq!(
                eventloop.options.max_packet_size().map(u64::from),
                Some(268_435_460),
                "a {session:?} session receives the full MQTT Remaining Length and fixed header"
            );
            assert_eq!(eventloop.options.read_batch_size(), 1);
        }
    }

    #[nervix_primitives::test]
    async fn an_acknowledging_connection_advertises_its_window_and_headroom_as_receive_maximum() {
        struct Advertisement {
            window: NonZeroU64,
            headroom: NonZeroUsize,
            advertised: u16,
        }

        let config = [entry("addr", "mqtt://127.0.0.1:1883")];
        let fixture = DnsFixture::start().await;
        let default = MqttReadAheadSettings::default().headroom();
        let configured = nonzero!(10usize);
        let advertisements = [
            Advertisement {
                window: nonzero!(1u64),
                headroom: default,
                advertised: 65,
            },
            Advertisement {
                window: nonzero!(2_000u64),
                headroom: default,
                advertised: 2_064,
            },
            Advertisement {
                window: nonzero!(65_471u64),
                headroom: default,
                advertised: u16::MAX,
            },
            Advertisement {
                window: nonzero!(65_472u64),
                headroom: default,
                advertised: u16::MAX,
            },
            Advertisement {
                window: NonZeroU64::MAX,
                headroom: default,
                advertised: u16::MAX,
            },
            Advertisement {
                window: nonzero!(1u64),
                headroom: configured,
                advertised: 11,
            },
            Advertisement {
                window: nonzero!(2_000u64),
                headroom: configured,
                advertised: 2_010,
            },
            Advertisement {
                window: nonzero!(65_525u64),
                headroom: configured,
                advertised: u16::MAX,
            },
            Advertisement {
                window: nonzero!(65_526u64),
                headroom: configured,
                advertised: u16::MAX,
            },
        ];
        for advertisement in advertisements {
            nervix_primitives::task::consume_budget().await;
            let read_ahead = MqttReadAheadSettings::resolve(Some(advertisement.headroom))
                .assured("the fixture's headroom fits the native channel");
            let UnstartedConnection { eventloop, .. } = MqttTopicIngestorPlan::client_from_config(
                &config,
                "windowed",
                MqttSession::Persistent,
                IngestorAcknowledgement::of(Some(advertisement.window), read_ahead),
                fixture.dns.clone(),
            )
            .expect("an acknowledging MQTT client is valid");

            assert_eq!(
                eventloop.options.receive_maximum(),
                Some(advertisement.advertised),
                "a window of {} is advertised with a headroom of {}, as far as MQTT can carry",
                advertisement.window,
                advertisement.headroom
            );
        }
        let UnstartedConnection { eventloop, .. } = MqttTopicIngestorPlan::client_from_config(
            &config,
            "on-receipt",
            MqttSession::Clean,
            IngestorAcknowledgement::of(None, MqttReadAheadSettings::default()),
            fixture.dns.clone(),
        )
        .expect("a client that acknowledges on receipt is valid");
        assert_eq!(
            eventloop.options.receive_maximum(),
            None,
            "a client that acknowledges every publish on receipt advertises no window"
        );
    }

    #[test]
    fn read_ahead_reserves_the_receive_maximum_and_separate_qos_zero_headroom() {
        let default = MqttReadAheadSettings::default();
        let on_receipt = IngestorAcknowledgement::of(None, default);
        assert_eq!(on_receipt.read_ahead().get(), 64);
        assert_eq!(
            on_receipt.request_capacity(),
            NonZeroUsize::MIN,
            "a connection that acknowledges on receipt queues one request at a time"
        );

        let sequential = IngestorAcknowledgement::of(Some(NonZeroU64::MIN), default);
        assert_eq!(
            sequential,
            IngestorAcknowledgement::Manual {
                receive_maximum: nonzero!(65u16),
                headroom: nonzero!(64usize),
            }
        );
        assert_eq!(sequential.read_ahead().get(), 129);
        assert_eq!(sequential.request_capacity().get(), 65);

        let parallel = IngestorAcknowledgement::of(Some(nonzero!(2_000u64)), default);
        assert_eq!(
            parallel,
            IngestorAcknowledgement::Manual {
                receive_maximum: nonzero!(2_064u16),
                headroom: nonzero!(64usize),
            }
        );
        assert_eq!(parallel.read_ahead().get(), 2_128);
        assert_eq!(parallel.request_capacity().get(), 2_064);

        let wide = IngestorAcknowledgement::of(Some(nonzero!(70_000u64)), default);
        assert_eq!(
            wide,
            IngestorAcknowledgement::Manual {
                receive_maximum: NonZeroU16::MAX,
                headroom: nonzero!(64usize),
            }
        );
        assert_eq!(wide.read_ahead().get(), 65_599);
        assert_eq!(wide.request_capacity().get(), usize::from(u16::MAX));
    }

    #[test]
    fn a_configured_headroom_sizes_the_advertised_window_qos_zero_quota_and_no_ack_read_ahead() {
        let read_ahead = MqttReadAheadSettings::resolve(Some(nonzero!(3usize)))
            .assured("three publishes fit the native channel");

        let on_receipt = IngestorAcknowledgement::of(None, read_ahead);
        assert_eq!(
            on_receipt,
            IngestorAcknowledgement::OnReceipt {
                headroom: nonzero!(3usize)
            }
        );
        assert_eq!(
            on_receipt.read_ahead().get(),
            3,
            "NO ACK reads ahead exactly the configured headroom"
        );
        assert_eq!(on_receipt.request_capacity(), NonZeroUsize::MIN);

        let sequential = IngestorAcknowledgement::of(Some(NonZeroU64::MIN), read_ahead);
        assert_eq!(
            sequential,
            IngestorAcknowledgement::Manual {
                receive_maximum: nonzero!(4u16),
                headroom: nonzero!(3usize),
            }
        );
        assert_eq!(
            sequential.read_ahead().get(),
            7,
            "the advertised window and a QoS 0 quota of the configured headroom"
        );
        assert_eq!(sequential.request_capacity().get(), 4);

        let wide = IngestorAcknowledgement::of(Some(nonzero!(70_000u64)), read_ahead);
        assert_eq!(
            wide,
            IngestorAcknowledgement::Manual {
                receive_maximum: NonZeroU16::MAX,
                headroom: nonzero!(3usize),
            },
            "MQTT still caps the advertised Receive Maximum at 65,535"
        );
        assert_eq!(wide.read_ahead().get(), 65_538);
    }

    #[test]
    fn instances_conflict_exactly_when_their_rendered_identities_repeat() {
        let shared = vec![
            config_with_client_id("fixed-client"),
            config_with_client_id("fixed-client"),
        ];
        assert_eq!(
            MqttTopicIngestorPlan::identity_conflict(&shared),
            Some(MqttClientIdError::SharedIdentity {
                client_id: "fixed-client".to_string(),
                instances: nonzero!(2u64),
            })
        );
        // However the template spelled its placeholder, each instance rendered its own identity.
        let rendered = vec![
            config_with_client_id("templated-0"),
            config_with_client_id("templated-1"),
        ];
        assert_eq!(MqttTopicIngestorPlan::identity_conflict(&rendered), None);
        let defaults = vec![Vec::new(), Vec::new()];
        assert_eq!(MqttTopicIngestorPlan::identity_conflict(&defaults), None);
        let single = vec![config_with_client_id("fixed-client")];
        assert_eq!(MqttTopicIngestorPlan::identity_conflict(&single), None);
        // Only the instances that render it alike share an identity.
        let partly = vec![
            config_with_client_id("orders-a"),
            config_with_client_id("orders-b"),
            config_with_client_id("orders-a"),
        ];
        assert_eq!(
            MqttTopicIngestorPlan::identity_conflict(&partly),
            Some(MqttClientIdError::SharedIdentity {
                client_id: "orders-a".to_string(),
                instances: nonzero!(2u64),
            })
        );
    }

    #[nervix_primitives::test]
    async fn prepared_clients_keep_each_units_read_ahead_count_separate() {
        let fixture = DnsFixture::start().await;
        let first_unit = resolving_node(&fixture);
        let second_unit = resolving_node(&fixture);
        let prepared =
            MqttTopicIngestorPlan::new(settings("mqtt://127.0.0.1:1883", MqttSession::Persistent));
        let first = MqttTopicIngestor::open(prepared.clone(), &first_unit.host(), 0)
            .await
            .expect("an MQTT ingestor opens without connecting");
        let second = MqttTopicIngestor::open(prepared, &second_unit.host(), 0)
            .await
            .expect("an MQTT ingestor opens without connecting");

        for _ in 0..3 {
            first.read_ahead_reports.overflow.record_dropped_payload();
        }
        for _ in 0..7 {
            second.read_ahead_reports.overflow.record_dropped_payload();
        }

        assert_eq!(first_unit.observations().dropped_payloads, 3);
        assert_eq!(second_unit.observations().dropped_payloads, 7);
        assert!(Arc::ptr_eq(&first.plan.instances, &second.plan.instances));
    }

    #[nervix_primitives::test]
    async fn retirement_keeps_matching_session_identities_and_releases_obsolete_ones() {
        let fixture = DnsFixture::start().await;
        let mut declared = settings("mqtt://127.0.0.1:1883", MqttSession::Persistent);
        declared.default_client_id = ingestor_client_id("domain", "events");
        let singleton = MqttTopicIngestorPlan::new(declared);
        assert_eq!(
            singleton
                .client(0, &fixture.dns)
                .assured("the ingestor plan is valid")
                .eventloop
                .options
                .client_id(),
            "domain~events"
        );
        assert_eq!(retiring_instances(&singleton, None), vec![0]);
        assert!(retiring_instances(&singleton, Some(&singleton)).is_empty());

        let mut parallel = singleton.clone();
        parallel.instances = vec![parallel.instances[0].clone(); 2].into();
        assert_eq!(
            parallel
                .client(0, &fixture.dns)
                .assured("the ingestor plan is valid")
                .eventloop
                .options
                .client_id(),
            "domain~events~0"
        );
        assert_eq!(
            parallel
                .client(1, &fixture.dns)
                .assured("the ingestor plan is valid")
                .eventloop
                .options
                .client_id(),
            "domain~events~1"
        );
        assert_eq!(retiring_instances(&singleton, Some(&parallel)), vec![0]);

        let mut expanded = parallel.clone();
        expanded.instances = vec![expanded.instances[0].clone(); 3].into();
        assert!(retiring_instances(&parallel, Some(&expanded)).is_empty());
        assert_eq!(retiring_instances(&expanded, Some(&parallel)), vec![2]);

        let mut different_topic = parallel.clone();
        different_topic.subscribe_filter = "$share/domain~events/replacement".to_string();
        assert_eq!(
            retiring_instances(&parallel, Some(&different_topic)),
            vec![0, 1]
        );

        let mut explicit = singleton.clone();
        let mut explicit_instances = explicit.instances.to_vec();
        explicit_instances[0].push(entry("client_id", "provided-0"));
        explicit.instances = explicit_instances.into();
        let mut explicit_expanded = explicit.clone();
        let mut expanded_instances = explicit_expanded.instances.to_vec();
        expanded_instances.push(vec![
            entry("addr", "mqtt://127.0.0.1:1883"),
            entry("client_id", "provided-1"),
        ]);
        explicit_expanded.instances = expanded_instances.into();
        assert!(retiring_instances(&explicit, Some(&explicit_expanded)).is_empty());
        assert_eq!(
            retiring_instances(&explicit_expanded, Some(&explicit)),
            vec![1]
        );
        let mut repeated_identity = explicit.clone();
        repeated_identity.instances = vec![repeated_identity.instances[0].clone(); 2].into();
        assert_eq!(retiring_instances(&repeated_identity, None), vec![0]);
    }

    #[nervix_primitives::test]
    async fn sessions_tell_one_the_other_input_connects_from_one_it_never_connects() {
        let mut declared = settings("mqtt://127.0.0.1:1883", MqttSession::Persistent);
        declared.default_client_id = ingestor_client_id("domain", "events");
        let previous = MqttTopicIngestorPlan::new(declared);
        let mut retopic = previous.clone();
        retopic.subscribe_filter = "$share/domain~events/replacement".to_string();
        let mut moved = retopic.clone();
        moved.instances = vec![vec![entry("addr", "mqtt://127.0.0.2:1883")]].into();
        let previous_sessions = previous
            .sessions()
            .assured("the preceding fixture has valid session identities");
        let retopic_sessions = retopic
            .sessions()
            .assured("the re-topiced fixture has valid session identities");
        let moved_sessions = moved
            .sessions()
            .assured("the moved fixture has valid session identities");
        let first = BTreeSet::from([0]);

        // The same broker and client identity under another filter: both inputs connect one
        // session, whose retirement by either reaches the other.
        assert!(
            retopic_sessions
                .unshared_instances(Some(&previous_sessions))
                .is_empty()
        );
        assert_eq!(
            retopic_sessions.instances_sharing(&previous_sessions, &first),
            first
        );
        // Another broker: a session the preceding input never connects.
        assert_eq!(
            moved_sessions.unshared_instances(Some(&previous_sessions)),
            first
        );
        assert!(
            moved_sessions
                .instances_sharing(&previous_sessions, &first)
                .is_empty()
        );
        // Without another input every session is its own, and an instance not named shares nothing.
        assert_eq!(previous_sessions.unshared_instances(None), first);
        assert!(
            retopic_sessions
                .instances_sharing(&previous_sessions, &BTreeSet::new())
                .is_empty()
        );
    }

    #[nervix_primitives::test]
    async fn retirement_unsubscribes_and_sends_expiry_zero_even_when_unsubscribe_is_refused() {
        use crate::topic::scripted_broker::ScriptedBroker;

        let fixture = DnsFixture::start().await;
        let host = resolving_node(&fixture).host();
        for reason in [0x00, 0x11, 0x87] {
            nervix_primitives::task::consume_budget().await;
            let broker = ScriptedBroker::start().await;
            let plan =
                MqttTopicIngestorPlan::new(settings(&broker.addr(), MqttSession::Persistent));
            let observe = async {
                let mut connection = broker.accept().await;
                let (packet_type, body) = connection.read_packet().await;
                assert_eq!(packet_type, 10, "retirement sends UNSUBSCRIBE");
                assert_eq!(body[2], 0, "the unsubscribe carries no properties");
                let filter_length = usize::from(u16::from_be_bytes([body[3], body[4]]));
                assert_eq!(filter_length, plan.subscribe_filter.len());
                assert_eq!(&body[5..], plan.subscribe_filter.as_bytes());
                connection
                    .write(&[0xb0, 4, body[0], body[1], 0, reason])
                    .await;
                let (packet_type, body) = connection.read_packet().await;
                assert_eq!(packet_type, 14, "retirement sends DISCONNECT");
                assert_eq!(
                    body,
                    [0, 5, 0x11, 0, 0, 0, 0],
                    "DISCONNECT declares session expiry zero"
                );
            };
            let (result, ()) = timeout(Duration::from_secs(30), async {
                tokio::join!(plan.retire(&host, 0), observe)
            })
            .await
            .assured("the scripted exchange completes within its observation budget");
            if reason == 0x87 {
                let Err(error) = result else {
                    panic!("the broker's refusal must be reported");
                };
                assert!(matches!(
                    error.current_context(),
                    MqttTopicIngestorError::RetireInstance { instance: 0 }
                ));
                assert!(error.frames().any(|frame| matches!(frame.downcast_ref::<MqttTopicIngestorError>(), Some(MqttTopicIngestorError::UnsubscribeRefused { reasons }) if reasons == &[UnsubAckReason::NotAuthorized])));
            } else {
                result.assured("the broker released the subscription");
            }
        }
    }

    #[nervix_primitives::test]
    async fn retirement_of_a_silent_broker_ends_at_its_connection_budget() {
        use nervix_primitives::sync::CancellationToken;

        use crate::topic::scripted_broker::ScriptedBroker;

        let fixture = DnsFixture::start().await;
        let host = resolving_node(&fixture).host();
        let broker = ScriptedBroker::start().await;
        let plan = MqttTopicIngestorPlan::new(settings(&broker.addr(), MqttSession::Persistent));
        let budget = plan
            .client(0, &fixture.dns)
            .assured("the ingestor plan is valid")
            .eventloop
            .options
            .connect_timeout();
        let finished = CancellationToken::new();
        let observe = async {
            let _connection = broker.accept_without_reply().await;
            finished.cancelled().await;
        };
        let retire = async {
            let result = plan.retire(&host, 0).await;
            finished.cancel();
            result
        };
        let started = Instant::now();
        let (result, ()) = timeout(Duration::from_secs(30), async {
            tokio::join!(retire, observe)
        })
        .await
        .assured("the cleanup finishes within its observation budget");
        let Err(error) = result else {
            panic!("a broker that never answers cannot complete session cleanup");
        };
        assert!(started.elapsed() >= budget);
        let cleanup_timeout = error.frames().any(|frame| matches!(frame.downcast_ref::<MqttTopicIngestorError>(), Some(MqttTopicIngestorError::RetirementDeadline { budget: actual }) if *actual == budget));
        let connect_timeout = error.frames().any(|frame| {
            matches!(
                frame.downcast_ref::<MqttConnectionError>(),
                Some(MqttConnectionError::Driver(
                    rumqttc::ConnectionError::Timeout(_)
                ))
            )
        });
        assert!(
            cleanup_timeout || connect_timeout,
            "the report preserves its timeout owner: {error:#}"
        );
    }

    #[nervix_primitives::test]
    async fn a_shared_client_id_names_the_conflict_as_the_resume_failure() {
        let plan = MqttTopicIngestorPlan::new(MqttTopicIngestorSettings {
            instances: vec![
                config_with_client_id("fixed-client"),
                config_with_client_id("fixed-client"),
            ]
            .into(),
            default_client_id: ingestor_client_id("default", "mqtt_notifications"),
            share_group: "default~mqtt_notifications".to_string(),
            topic: "notifications".to_string(),
            session: MqttSession::Persistent,
            qos: MqttQos::Qos1,
            acknowledgement_window: Some(nonzero!(1u64)),
            read_ahead: MqttReadAheadSettings::default(),
        });
        assert_eq!(
            plan.subscribe_filter,
            "$share/default~mqtt_notifications/notifications"
        );
        assert_eq!(
            plan.client_id_conflict.as_ref().map(ToString::to_string),
            Some(
                "MQTT client_id 'fixed-client' is shared by 2 instances; use {{instance}} in \
                 client_id for multi-instance MQTT ingestors"
                    .to_string()
            )
        );
    }

    #[nervix_primitives::test]
    async fn client_builder_uses_configured_or_default_client_id() {
        build_client(&[entry("addr", "mqtt://broker.example.com:1883")])
            .await
            .expect("must build client from default id");
        build_client(&[
            entry("addr", "mqtt://broker.example.com:1883"),
            entry("client_id", "explicit-client"),
        ])
        .await
        .expect("must build client from explicit id");
    }

    #[nervix_primitives::test]
    async fn client_builder_requires_addr() {
        let error = build_client_error(&[], "missing mqtt addr").await;
        assert!(matches!(
            error.current_context(),
            MqttTopicIngestorError::ClientConfig
        ));
        assert!(
            matches!(
                error.downcast_ref::<nervix_models::ClientConfigSchemaError>(),
                Some(nervix_models::ClientConfigSchemaError::MissingRequired { key: "addr" })
            ),
            "missing MQTT address should preserve its typed schema cause: {error:#}"
        );
    }

    #[nervix_primitives::test]
    async fn a_connection_carries_its_clients_credentials_keep_alive_and_admission_bound() {
        let connection = build_client(&[
            entry("addr", "mqtt://broker.example.com:1883"),
            entry("username", "nervix"),
            entry("password", "s3cret"),
            entry("keep_alive_ms", "7000"),
            entry("max_packet_size", "32768"),
        ])
        .await
        .expect("a client declaring every key builds");
        assert_eq!(
            connection.eventloop.options.auth(),
            &rumqttc::ConnectAuth::UsernamePassword {
                username: "nervix".to_string(),
                password: bytes::Bytes::from_static(b"s3cret"),
            }
        );
        assert_eq!(
            connection.eventloop.options.keep_alive(),
            Duration::from_secs(7)
        );
        assert_eq!(connection.admission.get(), 32_768);
        assert_eq!(
            connection
                .eventloop
                .options
                .max_packet_size()
                .map(u64::from),
            Some(MQTT_MAXIMUM_PACKET_BYTES),
            "the declared admission bound never replaces the advertised protocol bound"
        );
    }

    #[nervix_primitives::test]
    async fn client_keeps_the_schemas_refusal_of_an_address_or_a_tls_configuration() {
        let error = build_client_error(
            &[entry("addr", "not a URL")],
            "an invalid MQTT address must fail",
        )
        .await;
        assert!(matches!(
            error.current_context(),
            MqttTopicIngestorError::ClientConfig
        ));
        assert!(
            matches!(
                error.downcast_ref::<nervix_models::ClientConfigSchemaError>(),
                Some(nervix_models::ClientConfigSchemaError::InvalidValue { key, .. }) if key == "addr"
            ),
            "{error:#}"
        );

        let error = build_client_error(
            &[entry("addr", "mqtts://localhost:8883")],
            "MQTTS requires an explicit CA file",
        )
        .await;
        assert!(matches!(
            error.current_context(),
            MqttTopicIngestorError::ClientConfig
        ));
        assert!(
            matches!(
                error.downcast_ref::<nervix_models::ClientConfigSchemaError>(),
                Some(nervix_models::ClientConfigSchemaError::RequiresKey {
                    key: "addr",
                    required: "tls_ca_file",
                })
            ),
            "{error:#}"
        );

        let root = tempfile::tempdir().expect("temporary MQTT TLS directory should open");
        let ca = root.path().join("ca.pem");
        let cert = root.path().join("client.pem");
        std::fs::write(&ca, b"test CA").expect("the MQTT CA fixture should be writable");
        std::fs::write(&cert, b"test certificate")
            .expect("the MQTT certificate fixture should be writable");
        let error = build_client_error(
            &[
                entry("addr", "mqtts://localhost:8883"),
                entry("tls_ca_file", &ca.to_string_lossy()),
                entry("tls_cert_file", &cert.to_string_lossy()),
            ],
            "a client certificate without a key must fail",
        )
        .await;
        assert!(matches!(
            error.current_context(),
            MqttTopicIngestorError::ClientConfig
        ));
        assert!(
            matches!(
                error.downcast_ref::<nervix_models::ClientConfigSchemaError>(),
                Some(nervix_models::ClientConfigSchemaError::RequiresKey {
                    key: "tls_cert_file",
                    required: "tls_key_file",
                })
            ),
            "{error:#}"
        );
    }

    #[nervix_primitives::test]
    async fn rejected_publishes_replay_in_order_before_the_connection_is_read() {
        use crate::topic::scripted_broker::ScriptedBroker;

        let fixture = DnsFixture::start().await;
        let host = resolving_node(&fixture).host();
        let broker = ScriptedBroker::start().await;
        let plan = MqttTopicIngestorPlan::new(settings(&broker.addr(), MqttSession::Persistent));
        let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
            .await
            .expect("an MQTT ingestor opens without connecting");
        let grant = async {
            let mut connection = broker.accept().await;
            connection.grant_subscription().await;
            connection
        };
        let (resumed, mut connection) = tokio::join!(ingestor.resume(&host), grant);
        resumed.expect("the scripted broker granted the subscription");
        // The connection reads this publish into its read-ahead, behind the rejected ones.
        connection.write_publish(3, b"3").await;
        let first = MqttTopicIngestorPosition {
            publish: Publish::new("events", QoS::AtLeastOnce, b"1".to_vec(), None),
        };
        let second = MqttTopicIngestorPosition {
            publish: Publish::new("events", QoS::AtLeastOnce, b"2".to_vec(), None),
        };
        ingestor
            .reject(&[first, second])
            .await
            .expect("rejecting on a live connection queues the replay");

        let cancellation = IngestorReadCancellation::new();
        let replayed = timeout(
            Duration::from_secs(30),
            ingestor.next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: nonzero!(2usize),
                    batch_timeout: None,
                },
                &cancellation,
            ),
        )
        .await
        .expect("the replay is delivered without waiting for the connection")
        .expect("the replay is delivered before the connection is read");
        let read = timeout(
            Duration::from_secs(30),
            ingestor.next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &cancellation,
            ),
        )
        .await
        .expect("the client received the publish within its observation budget")
        .expect("the scripted broker keeps the connection open");

        let mut payloads = Vec::new();
        for batch in [replayed, read] {
            let IngestorBatch::Messages(messages) = batch else {
                panic!("an uncancelled read is delivered as messages");
            };
            for message in &messages {
                payloads.push(message.payload().to_vec());
            }
        }
        assert_eq!(
            payloads,
            [b"1".to_vec(), b"2".to_vec(), b"3".to_vec()],
            "the rejected publishes come back in order, ahead of what the connection read"
        );
        assert!(ingestor.replay.is_empty());
    }

    #[nervix_primitives::test]
    async fn a_broker_whose_name_does_not_resolve_fails_the_resume_with_the_lookup() {
        let fixture = DnsFixture::start().await;
        fixture.deny("missing.nervix.test");
        let host = resolving_node(&fixture).host();
        let plan = MqttTopicIngestorPlan::new(settings(
            "mqtt://missing.nervix.test:1883",
            MqttSession::Clean,
        ));
        let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
            .await
            .expect("an MQTT ingestor opens without connecting");

        let resumed = ingestor.resume(&host).await;
        let Err(error) = resumed else {
            panic!("a broker whose name does not exist cannot be reached");
        };

        assert!(matches!(
            error.current_context(),
            IngestorError::Resume { connector: "MQTT" }
        ));
        assert!(matches!(
            error.downcast_ref::<MqttTopicIngestorError>(),
            Some(MqttTopicIngestorError::Connect)
        ));
        assert!(
            matches!(
                error.downcast_ref::<MqttConnectionError>(),
                Some(MqttConnectionError::Resolve {
                    host,
                    failure: DnsLookupFailure::NameNotFound,
                }) if host == "missing.nervix.test"
            ),
            "{error:?}"
        );
        // DESCRIBE INGESTOR shows the deepest context, the resolver's own lookup error.
        let lookup = error
            .downcast_ref::<DnsLookupError>()
            .assured("the resolver's error is the deepest context");
        assert_eq!(
            lookup.to_string(),
            "resolving 'missing.nervix.test' failed: the name does not exist"
        );
        assert!(ingestor.needs_resume());
    }

    #[nervix_primitives::test]
    async fn an_ingestor_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let plan =
            MqttTopicIngestorPlan::new(settings("mqtt://127.0.0.1:1883", MqttSession::Clean));
        let unresolving = FakeIngestorHost::default();

        let Err(error) = MqttTopicIngestor::open(plan, &unresolving.host(), 0).await else {
            panic!("an ingestor that dials by name needs its node's resolver");
        };

        assert!(matches!(
            error.current_context(),
            IngestorError::Open { connector: "MQTT" }
        ));
        assert_eq!(
            error.downcast_ref::<HostServiceError>(),
            Some(&HostServiceError::DnsNotInstalled)
        );
    }

    #[nervix_primitives::test]
    async fn retiring_a_session_on_a_node_without_its_resolver_builds_no_cleanup_client() {
        let plan =
            MqttTopicIngestorPlan::new(settings("mqtt://127.0.0.1:1883", MqttSession::Persistent));
        let unresolving = FakeIngestorHost::default();

        let Err(error) = plan.retire(&unresolving.host(), 0).await else {
            panic!("a cleanup connection dials by name, so it needs its node's resolver");
        };

        assert!(matches!(
            error.current_context(),
            MqttTopicIngestorError::RetireInstance { instance: 0 }
        ));
        assert!(
            error.frames().any(|frame| matches!(
                frame.downcast_ref::<MqttTopicIngestorError>(),
                Some(MqttTopicIngestorError::BuildClient)
            )),
            "the refused resolver is why no cleanup client was built: {error:?}"
        );
        assert_eq!(
            error.downcast_ref::<HostServiceError>(),
            Some(&HostServiceError::DnsNotInstalled)
        );
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_read_tests.rs"]
mod read_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod plan_properties;

#[cfg(all(test, feature = "shuttle"))]
#[path = "ingestor_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[path = "ingestor/overflow_fixture.rs"]
mod overflow_fixture;
