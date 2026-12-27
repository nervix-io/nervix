//! The `NATS SUBJECT` ingestor: a queue subscription to Core NATS, and how every NATS ingestor's
//! client connects.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** How a NATS ingestor's client connects, for the `NATS SUBJECT` and the `NATS STREAM`
//!   ingestor alike: it reports its connection's loss to the instance instead of reconnecting in
//!   the background, hands each refusal notice of the server to the instance's entity, and gives
//!   each subscription the capacity its entity asks for. The
//!   queue subscription each `NATS SUBJECT` instance reads through, its end when the connection is
//!   lost or the server refuses the subscription, after every message the client received before
//!   that, and each message's borrowed headers, subject and reply metadata, which a `NATS STREAM`
//!   delivery reads through too.
//! - **Depends on.** The connector contract's broker ingestor and its host handle, through which an
//!   instance takes the node's bounded executor; the crate's client connection options and its
//!   reading of its server's refusals; typed client configuration entries and vocabulary names;
//!   `error-stack`; `futures-util`'s streams; the primitives boundary's channels; and `async-nats`.
//! - **Must not know.** Runtime collectors, relays, branches, schedules, registry state, or Plexus.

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
        executor,
        cancellation,
        reason = "the NATS subject ingestor runs its client's credential work and the look at its \
                  refused TLS files on its node's bounded executor, and stops its instance on a \
                  receive-limit failure"
    )
)]

use std::{num::NonZeroUsize, time::Duration};

use async_nats::{
    Client as NatsClient, ConnectError, Event as NatsEvent, Message as NatsMessage, Subscriber,
};
use async_trait::async_trait;
use error_stack::Report;
use futures_util::StreamExt as _;
use nervix_connector::{
    BrokerIngestorConnector, IngestMessageHeaders, IngestMessageMetadata, IngestMetadataRow,
    IngestMetadataValues, IngestRowHeaders, IngestorBatch, IngestorBatchRequest, IngestorConnector,
    IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation, IngestorResult,
    IngestorResume, IngestorSuspendDrain,
};
use nervix_execution::Executor;
use nervix_models::{
    ClientConfigEntry, ConnectorKind, IngestorEntityCapabilities, NatsQueueGroupName,
    NatsSubjectName,
};
use nervix_primitives::{
    sync::mpsc::{self, error::TrySendError},
    time::{Instant, timeout_at},
};
use thiserror::Error;

use crate::{
    answer::{NatsAnswer, NatsRefusalWatch, NatsRefusals},
    client::{NatsClientOptions, NatsClientOptionsError},
};

/// The lost connections a client holds for its instance until the instance hears of them: one,
/// because an instance ends its subscription or its pull on the first.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an instance ends its subscription or pull on the first lost-connection signal, \
                  so a second pending signal would carry nothing"
    )
)]
pub(crate) const PENDING_LOSS_SIGNALS: usize = 1;

/// Fallback bound for draining a Core NATS subscription before suspending when the client has no
/// configured request timeout.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "fallback bound when async_nats::Client::timeout() is unset so an unresponsive \
                  broker never stalls suspension indefinitely"
    )
)]
const DEFAULT_SUSPEND_DRAIN_BUDGET: Duration = Duration::from_secs(5);

/// How many messages each subscription of a NATS ingestor's connection holds before its instance
/// reads them. The driver drops what arrives for a full subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NatsSubscriptionCapacity {
    /// The driver's own default, which a `NATS SUBJECT` subscription keeps: Core NATS pushes each
    /// message the moment it is published, and the driver drops what does not fit as a slow
    /// consumer.
    Driver,
    /// Exactly this many messages: a `NATS STREAM` pull's inbox, which holds every delivery one
    /// pull request may bring.
    Messages(NonZeroUsize),
}

/// Why a NATS ingestor could not connect or subscribe.
#[derive(Debug, Error)]
pub enum NatsSubjectIngestorError {
    #[error("invalid {connector} client configuration", connector = ConnectorKind::Nats)]
    ClientConfig,
    #[error("failed to prepare {connector} client credentials on the node executor", connector = ConnectorKind::Nats)]
    ClientPreparation,
    #[error("failed to connect {connector} client", connector = ConnectorKind::Nats)]
    Connect,
    #[error("failed to subscribe to {connector} subject '{subject}'", connector = ConnectorKind::Nats)]
    Subscribe { subject: String },
    #[error("failed to flush the {connector} subscription", connector = ConnectorKind::Nats)]
    Flush,
    /// The client lost its connection to the server, which ends the subscription that connection
    /// carried.
    #[error("{connector} connection lost", connector = ConnectorKind::Nats)]
    ConnectionLost,
}

type NatsSubjectIngestorResult<T> = Result<T, Report<NatsSubjectIngestorError>>;

/// What one NATS ingestor subscribes to: its resolved client entries, the subject, and the queue
/// group every instance joins.
///
/// The executor its client's credential work runs on reaches each instance through its host
/// handle.
#[derive(Clone)]
pub struct NatsSubjectIngestorPlan {
    config: Vec<ClientConfigEntry>,
    subject: NatsSubjectName,
    queue_group: NatsQueueGroupName,
}

/// One instance's connection and queue subscription, kept together because the subscription
/// lives only as long as its client, with the signal the client raises when it loses the
/// connection.
struct NatsSubscription {
    _client: NatsClient,
    subscriber: Subscriber,
    /// Receives a signal when the client loses its connection to the server, and ends once the
    /// client's connection task has ended.
    connection_lost: mpsc::Receiver<()>,
    /// The server's refusal of the subscription, which it states in a notice of its own once it
    /// read the subscription, and after which it delivers nothing to it.
    refusals: NatsRefusalWatch,
}

/// What a subscription's wait for its next message ended with.
enum NatsReceipt {
    Message(NatsMessage),
    /// The subscription ended: the client lost its connection, or the subscription's stream ended
    /// with the client's connection task.
    Ended,
    /// The server refused the subscription, so it delivers nothing to it.
    Refused(NatsAnswer),
}

impl NatsSubscription {
    /// Waits for the next message the subscription delivers, or for the subscription to end.
    ///
    /// A message the client already received is taken before a lost connection or the server's
    /// refusal ends the subscription, so neither discards what reached the client before it.
    async fn next_message(&mut self) -> NatsReceipt {
        nervix_primitives::select! {
            biased;
            message = self.subscriber.next() => match message {
                Some(message) => NatsReceipt::Message(message),
                // The client ends a subscription's stream only when its connection task ended,
                // which a lost connection the client did not restore does.
                None => NatsReceipt::Ended,
            },
            refusal = self.refusals.next() => NatsReceipt::Refused(refusal),
            _ = self.connection_lost.recv() => NatsReceipt::Ended,
        }
    }
}

impl NatsSubjectIngestorPlan {
    pub fn new(
        config: Vec<ClientConfigEntry>,
        subject: NatsSubjectName,
        queue_group: NatsQueueGroupName,
    ) -> Self {
        Self {
            config,
            subject,
            queue_group,
        }
    }

    /// Connects a client whose credential work runs on `executor`, and joins the queue group on
    /// the subject through it.
    ///
    /// The server reads the subscription after the client wrote it, and refuses one the client's
    /// user may not make in a notice of its own: the subscription then ends when that notice
    /// arrives.
    async fn subscribe(
        &self,
        executor: &Executor,
        receive_stop: nervix_connector::ClientReceiveStop,
    ) -> NatsSubjectIngestorResult<NatsSubscription> {
        let (lost, connection_lost) = mpsc::channel(PENDING_LOSS_SIGNALS);
        let (refusals, refused) = NatsRefusals::channel(
            IngestorEntityCapabilities::external_outcomes_of(NatsSubjectIngestor::KIND),
        );
        let client = Self::client_from_config(
            executor,
            &self.config,
            lost,
            refusals,
            NatsSubscriptionCapacity::Driver,
            receive_stop,
        )
        .await?;
        let subscriber = client
            .queue_subscribe(
                self.subject.as_str().to_string(),
                self.queue_group.as_str().to_string(),
            )
            .await
            .map_err(|source| {
                Report::new(source).change_context(NatsSubjectIngestorError::Subscribe {
                    subject: self.subject.as_str().to_string(),
                })
            })?;
        client.flush().await.map_err(|source| {
            Report::new(source).change_context(NatsSubjectIngestorError::Flush)
        })?;
        Ok(NatsSubscription {
            _client: client,
            subscriber,
            connection_lost,
            refusals: refused,
        })
    }

    /// Connects a client that signals `lost` when it loses its connection to the server, leaves in
    /// `refusals` each notice of its server that refuses one of its publishes or subscriptions, and
    /// gives each of its subscriptions `subscriptions` as its capacity.
    ///
    /// The host reopens a lost connection on its own reconnect cadence, so the client reports the
    /// loss instead of reconnecting in the background. The client cannot be told to make no
    /// attempt of its own, so it makes one before its connection task ends; the instance has
    /// ended its subscription by then, and that attempt only lets the task end. Every NATS
    /// ingestor entity connects through it. A login the server refuses fails the connection with
    /// that answer as its cause.
    pub(crate) async fn client_from_config(
        executor: &Executor,
        config: &[ClientConfigEntry],
        lost: mpsc::Sender<()>,
        refusals: NatsRefusals,
        subscriptions: NatsSubscriptionCapacity,
        receive_stop: nervix_connector::ClientReceiveStop,
    ) -> NatsSubjectIngestorResult<NatsClient> {
        let prepared = match NatsClientOptions::from_config(executor, config).await {
            Ok(prepared) => prepared,
            Err(report) => {
                let context = match report.current_context() {
                    NatsClientOptionsError::CredentialsPreparation => {
                        NatsSubjectIngestorError::ClientPreparation
                    }
                    _ => NatsSubjectIngestorError::ClientConfig,
                };
                return Err(report.change_context(context));
            }
        };
        let prepared = prepared.stopping_on_receive_limit(receive_stop);
        let mut options = prepared
            .options
            .max_reconnects(1)
            .event_callback(move |event| {
                let lost = lost.clone();
                let refusals = refusals.clone();
                async move {
                    refusals.observe(&event);
                    if let NatsEvent::Disconnected = event {
                        Self::signal_connection_lost(&lost);
                    }
                }
            });
        if let NatsSubscriptionCapacity::Messages(capacity) = subscriptions {
            options = options.subscription_capacity(capacity.get());
        }
        let connected = options.connect(prepared.address).await;
        let source = match connected {
            Ok(client) => return Ok(client),
            Err(source) => source,
        };
        match prepared.tls_files.refusal(&source).await {
            Some(refused) => Err(refused.change_context(NatsSubjectIngestorError::Connect)),
            None => Err(Self::connection_failure(source)),
        }
    }

    /// The failure of a connection the server or the network refused. A refused login is the
    /// server's answer, which states the cause by itself; the driver's error that carries it would
    /// state it a second time.
    fn connection_failure(source: ConnectError) -> Report<NatsSubjectIngestorError> {
        match NatsAnswer::of_connection(&source) {
            Some(answer) => Report::new(answer).change_context(NatsSubjectIngestorError::Connect),
            None => Report::new(source).change_context(NatsSubjectIngestorError::Connect),
        }
    }

    /// Tells the instance whose client lost its connection that its subscription ended.
    fn signal_connection_lost(lost: &mpsc::Sender<()>) {
        match lost.try_send(()) {
            Ok(()) => {}
            // A loss is already pending, and the instance ends its subscription on the first one.
            Err(TrySendError::Full(())) => {}
            // The instance already ended this subscription and no longer listens for its end.
            Err(TrySendError::Closed(())) => {}
        }
    }
}

/// One received NATS message, whose headers are its ingest headers, each value visited under its
/// own name.
pub struct NatsMessageHeaders {
    message: NatsMessage,
}

impl NatsMessageHeaders {
    /// The headers of `message`, which every NATS ingestor entity reads as its ingest headers.
    pub(crate) fn new(message: NatsMessage) -> Self {
        Self { message }
    }

    /// The payload of the message these headers belong to.
    pub(crate) fn payload(&self) -> &[u8] {
        &self.message.payload
    }
}

impl IngestMessageHeaders for NatsMessageHeaders {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        let Some(headers) = self.message.headers.as_ref() else {
            return;
        };
        for (name, value) in headers.iter_ordered() {
            visit(name, value);
        }
    }
}

impl IngestMessageMetadata for NatsMessageHeaders {
    fn payload_bytes(&self) -> usize {
        self.message.payload.len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        values.string(self.message.subject.as_str());
        match self.message.reply.as_ref() {
            Some(reply) => values.string(reply.as_str()),
            None => values.absent(),
        }
    }
}

pub struct NatsSubjectIngestorMessage {
    headers: NatsMessageHeaders,
    position: (),
}

impl IngestorMessage for NatsSubjectIngestorMessage {
    type Position = ();

    fn payload(&self) -> &[u8] {
        &self.headers.message.payload
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.headers
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: &self.headers,
            headers: IngestRowHeaders::Borrowed(&self.headers),
            position: None,
        }
    }
}

/// One NATS ingestor instance: its queue subscription, absent while suspended or reconnecting.
pub struct NatsSubjectIngestor {
    plan: NatsSubjectIngestorPlan,
    /// The node's bounded executor, taken from the host handle the instance opened with, which
    /// the credential work of every client the instance connects runs on.
    executor: Executor,
    subscription: Option<NatsSubscription>,
}

impl NatsSubjectIngestor {
    /// `failure` beneath the contract's failure of the operation it ended: a misconfiguration
    /// where the server's answer beneath it is one the ingestor declares so, and otherwise
    /// `operation`, which the host tries again on its schedule.
    fn beneath(
        failure: Report<NatsSubjectIngestorError>,
        operation: IngestorError,
    ) -> Report<IngestorError> {
        if NatsAnswer::misconfigures(
            &failure,
            IngestorEntityCapabilities::external_outcomes_of(Self::KIND),
        ) {
            return failure.change_context(IngestorError::Misconfigured {
                connector: ConnectorKind::Nats.keyword(),
            });
        }
        failure.change_context(operation)
    }
}

impl nervix_connector::ConnectorDeclarations for NatsSubjectIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_nats_declarations::NatsDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for NatsSubjectIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Nats(nervix_models::NatsIngestorEntity::Subject);

    type Plan = NatsSubjectIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            Ok(Self {
                plan,
                executor: host.executor(),
                subscription: None,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.subscription.is_none()
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        self.subscription = None;
        Ok(())
    }

    /// Connects and subscribes when the instance holds no subscription. The host shows a refused
    /// login as `misconfigured:` and retries from the initial reconnect delay up to its maximum.
    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if self.subscription.is_none() {
            let subscribed = self
                .plan
                .subscribe(&self.executor, host.client_receive_stop())
                .await;
            match subscribed {
                Ok(subscription) => self.subscription = Some(subscription),
                Err(failure) => {
                    return Err(Self::beneath(
                        failure,
                        IngestorError::Resume {
                            connector: ConnectorKind::Nats.keyword(),
                        },
                    ));
                }
            }
        }
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.subscription = None;
        Ok(())
    }
}

#[async_trait]
impl BrokerIngestorConnector for NatsSubjectIngestor {
    type Message = NatsSubjectIngestorMessage;
    type Position = ();

    async fn drain_before_suspend(
        &mut self,
        _mode: IngestorSuspendDrain,
    ) -> IngestorResult<Vec<Self::Message>> {
        let Some(mut subscription) = self.subscription.take() else {
            return Ok(Vec::new());
        };
        let budget = match subscription._client.timeout() {
            Some(timeout) => timeout.min(DEFAULT_SUSPEND_DRAIN_BUDGET),
            None => DEFAULT_SUSPEND_DRAIN_BUDGET,
        };
        let Some(deadline) = Instant::now().checked_add(budget) else {
            return Ok(Vec::new());
        };
        let drain_request = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait for a NATS subscription UNSUB+PING drain before suspending",
            timeout_at(deadline, subscription.subscriber.drain())
        )
        .await;
        if !matches!(drain_request, Ok(Ok(()))) {
            return Ok(Vec::new());
        }
        let mut drained = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let receipt = nervix_primitives::declare_timer!(
                deadline,
                "Bounds draining messages already pushed by the NATS server before UNSUB",
                timeout_at(deadline, subscription.next_message())
            )
            .await;
            match receipt {
                Ok(NatsReceipt::Message(message)) => {
                    drained.push(NatsSubjectIngestorMessage {
                        headers: NatsMessageHeaders { message },
                        position: (),
                    });
                }
                Ok(NatsReceipt::Ended | NatsReceipt::Refused(_)) | Err(_) => break,
            }
        }
        Ok(drained)
    }

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        _request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        let Some(subscription) = self.subscription.as_mut() else {
            return Ok(IngestorBatch::ResumeRequired);
        };
        let Some(receipt) = cancellation
            .unless_cancelled(subscription.next_message())
            .await
        else {
            return Ok(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            });
        };
        let message =
            match receipt {
                NatsReceipt::Message(message) => message,
                NatsReceipt::Ended => {
                    // The subscription ended with its connection. The host shows the loss as a
                    // transient status and resumes the instance on its reconnect cadence, which
                    // connects again.
                    self.subscription = None;
                    return Err(Report::new(NatsSubjectIngestorError::ConnectionLost)
                        .change_context(IngestorError::Read {
                            connector: ConnectorKind::Nats.keyword(),
                        }));
                }
                NatsReceipt::Refused(refusal) => {
                    // The server delivers nothing to a subscription it refused, so the instance lets it
                    // go and the host shows the setup's refusal until a subscription is admitted.
                    self.subscription = None;
                    let refused =
                        Report::new(refusal).change_context(NatsSubjectIngestorError::Subscribe {
                            subject: self.plan.subject.as_str().to_string(),
                        });
                    return Err(Self::beneath(
                        refused,
                        IngestorError::Read {
                            connector: ConnectorKind::Nats.keyword(),
                        },
                    ));
                }
            };
        Ok(IngestorBatch::Messages(vec![NatsSubjectIngestorMessage {
            headers: NatsMessageHeaders { message },
            position: (),
        }]))
    }

    async fn acknowledge(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }

    async fn reject(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use nervix_connector_fake::FakeIngestorHost;
    use nervix_primitives::{sync::oneshot, time::timeout};

    use super::*;
    use crate::subject::scripted_server::ScriptedServer;

    /// How long a check waits for the ingestor to observe what the stand-in server did. It bounds a
    /// wait for an event that follows at once on a loopback connection, so only an ingestor that
    /// never observes it reaches the bound.
    const OBSERVATION_BOUND: Duration = Duration::from_secs(30);

    /// Where the client of a check that reads no refusal leaves its server's refusals.
    fn ingestor_refusals() -> NatsRefusals {
        let (refusals, _refused) = NatsRefusals::channel(
            IngestorEntityCapabilities::external_outcomes_of(NatsSubjectIngestor::KIND),
        );
        refusals
    }

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    /// The handle a check opens, resumes and reads its instance with: a node that provides the
    /// bounded executor the instance's client prepares its credentials on.
    fn host() -> IngestorHost {
        FakeIngestorHost::on(nervix_execution::Executor::default()).host()
    }

    #[test]
    fn a_subject_message_projects_its_concrete_subject_and_reply() {
        use nervix_connector::{RetainedIngestMetadata, RetainedIngestMetadataValue as Value};

        for reply in [None, Some("response.inbox")] {
            let reply_bytes = match reply {
                Some(reply) => reply.len(),
                None => 0,
            };
            let message = NatsSubjectIngestorMessage {
                headers: NatsMessageHeaders::new(NatsMessage {
                    subject: "orders.created".into(),
                    reply: reply.map(|reply| reply.to_string().into()),
                    payload: b"{}".as_slice().into(),
                    headers: None,
                    status: None,
                    description: None,
                    length: "orders.created".len() + 2 + reply_bytes,
                }),
                position: (),
            };
            let expected_reply = match reply {
                Some(reply) => Value::String(reply.to_string()),
                None => Value::Absent,
            };
            let retained = RetainedIngestMetadata::capture(message.metadata().fields);
            assert_eq!(
                retained.values(),
                &[Value::String("orders.created".to_string()), expected_reply]
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_cancelled_read_takes_nothing_and_leaves_the_next_message_to_the_next_read() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let (allow_delivery, delivery_allowed) = oneshot::channel::<()>();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let subscription = connection.expect_subscription().await;
            connection.answer_ping().await;
            delivery_allowed
                .await
                .expect("the test allows the delivery once its read was cancelled");
            connection
                .deliver(&subscription, b"delivered after the cancelled read")
                .await;
            // The connection stays open until the test has read the delivery.
            connection
        });
        let plan = NatsSubjectIngestorPlan::new(
            vec![entry("max_message_size", "1048576"), entry("addr", &addr)],
            NatsSubjectName::try_from("events".to_string()).expect("a valid subject"),
            NatsQueueGroupName::try_from("members".to_string()).expect("a valid queue group"),
        );
        let host = host();
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let mut ingestor = NatsSubjectIngestor::open(plan, &host, 0)
            .await
            .expect("opening a NATS ingestor does not connect");
        ingestor
            .resume(&host)
            .await
            .expect("the ingestor subscribes through the stand-in server");

        let cancellation = IngestorReadCancellation::new();
        cancellation.cancel();
        let interrupted = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, request, &cancellation),
        )
        .await
        .expect("a cancelled read ends at once")
        .expect("a cancelled read is not a failure");
        let IngestorBatch::Interrupted { gathered } = interrupted else {
            panic!("a read the host cancelled ends as interrupted");
        };
        assert!(gathered.is_empty(), "nothing was delivered to take");

        allow_delivery
            .send(())
            .expect("the scripted server waits for the delivery to be allowed");
        let batch = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, request, &IngestorReadCancellation::new()),
        )
        .await
        .expect("the delivered message reaches the ingestor")
        .expect("the delivered message is read");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the ingestor reads the delivered message as a batch");
        };
        let payloads = messages
            .iter()
            .map(|message| message.payload().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(
            payloads,
            vec![b"delivered after the cancelled read".to_vec()]
        );
        let _connection = script.await.expect("the scripted server ran its script");
    }

    /// The plan of an ingestor that joins queue group `members` on subject `events` through the
    /// server at `addr`.
    fn events_plan(addr: &str) -> NatsSubjectIngestorPlan {
        NatsSubjectIngestorPlan::new(
            vec![entry("max_message_size", "1048576"), entry("addr", addr)],
            NatsSubjectName::try_from("events".to_string()).expect("a valid subject"),
            NatsQueueGroupName::try_from("members".to_string()).expect("a valid queue group"),
        )
    }

    #[nervix_primitives::test]
    async fn a_refused_login_fails_the_resume_as_the_setup_s() {
        let server = ScriptedServer::start().await;
        let host = host();
        let mut ingestor = NatsSubjectIngestor::open(events_plan(&server.addr()), &host, 0)
            .await
            .expect("opening a NATS ingestor does not connect");
        let (resumed, ()) = timeout(
            OBSERVATION_BOUND,
            futures_util::future::join(ingestor.resume(&host), server.refuse_login()),
        )
        .await
        .expect("the refusal ends the resume within the bound");
        let error = resumed.expect_err("a refused login subscribes nothing");
        assert!(matches!(
            error.current_context(),
            IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::LoginRefused)
        );
        assert!(ingestor.needs_resume());
    }

    #[nervix_primitives::test]
    async fn a_refused_subscription_ends_the_read_as_the_setup_s_after_what_it_delivered() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let notice = "Permissions Violation for Subscription to \"events\" using queue \"members\"";
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let subscription = connection.expect_subscription().await;
            connection.answer_ping().await;
            connection.deliver(&subscription, b"delivered first").await;
            connection.refuse(notice).await;
            connection
        });
        let host = host();
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let mut ingestor = NatsSubjectIngestor::open(events_plan(&addr), &host, 0)
            .await
            .expect("opening a NATS ingestor does not connect");
        ingestor
            .resume(&host)
            .await
            .expect("the ingestor subscribes through the stand-in server");

        let first = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, request, &IngestorReadCancellation::new()),
        )
        .await
        .expect("the delivered message reaches the ingestor")
        .expect("what the subscription delivered is read before its refusal");
        let IngestorBatch::Messages(messages) = first else {
            panic!("the ingestor reads the delivered message as a batch");
        };
        assert_eq!(messages.len(), 1);

        let read = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, request, &IngestorReadCancellation::new()),
        )
        .await
        .expect("the refusal ends the read within the bound");
        let Err(error) = read else {
            panic!("a refused subscription delivers nothing more");
        };
        assert!(matches!(
            error.current_context(),
            IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::Refused {
                notice: notice.to_owned(),
            })
        );
        assert!(
            ingestor.needs_resume(),
            "the instance lets the refused subscription go and the host resumes it"
        );
        let _connection = script.await.expect("the scripted server ran its script");
    }

    #[nervix_primitives::test]
    async fn a_lost_connection_ends_the_subscription_after_what_it_delivered() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let subscription = connection.expect_subscription().await;
            // The ingestor flushes once it subscribed, so the subscription exists once that ping is
            // answered.
            connection.answer_ping().await;
            connection
                .deliver(&subscription, b"delivered before the loss")
                .await;
            // The server goes down: it ends the connection and refuses the client's own attempt
            // to reconnect.
            connection.end().await;
        });
        let plan = NatsSubjectIngestorPlan::new(
            vec![entry("max_message_size", "1048576"), entry("addr", &addr)],
            NatsSubjectName::try_from("events".to_string()).expect("a valid subject"),
            NatsQueueGroupName::try_from("members".to_string()).expect("a valid queue group"),
        );
        let host = host();
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let mut ingestor = NatsSubjectIngestor::open(plan, &host, 0)
            .await
            .expect("opening a NATS ingestor does not connect");
        assert!(
            ingestor.needs_resume(),
            "an opened ingestor has not subscribed yet"
        );
        let resumed = ingestor
            .resume(&host)
            .await
            .expect("the ingestor subscribes through the stand-in server");
        assert!(matches!(resumed, IngestorResume::Ready));

        let batch = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, request, &IngestorReadCancellation::new()),
        )
        .await
        .expect("the delivered message reaches the ingestor")
        .expect("the delivered message is read");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the ingestor reads the delivered message as a batch");
        };
        let payloads = messages
            .iter()
            .map(|message| message.payload().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(payloads, vec![b"delivered before the loss".to_vec()]);
        script.await.expect("the scripted server ran its script");

        let ended = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, request, &IngestorReadCancellation::new()),
        )
        .await
        .expect("the lost connection ends the wait for the next message");
        let Err(error) = ended else {
            panic!("a lost connection ends the subscription with an error");
        };
        assert!(matches!(
            error.current_context(),
            IngestorError::Read { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert!(matches!(
            error.downcast_ref::<NatsSubjectIngestorError>(),
            Some(NatsSubjectIngestorError::ConnectionLost)
        ));
        assert!(
            ingestor.needs_resume(),
            "the host reconnects an ingestor whose subscription ended through its resume"
        );

        let error = ingestor
            .resume(&host)
            .await
            .expect_err("the server is down, so the next resume cannot connect");
        assert!(matches!(
            error.downcast_ref::<NatsSubjectIngestorError>(),
            Some(NatsSubjectIngestorError::Connect)
        ));
        assert!(error.downcast_ref::<async_nats::ConnectError>().is_some());
    }

    /// The instance ends its subscription on the first loss, so a loss signalled while another is
    /// pending, or after the instance stopped listening, is dropped.
    #[test]
    fn a_lost_connection_is_signalled_once_and_not_after_the_instance_stopped_listening() {
        let (lost, mut connection_lost) = mpsc::channel(PENDING_LOSS_SIGNALS);
        NatsSubjectIngestorPlan::signal_connection_lost(&lost);
        NatsSubjectIngestorPlan::signal_connection_lost(&lost);
        assert!(
            connection_lost.try_recv().is_ok(),
            "the first loss is signalled"
        );
        assert!(
            connection_lost.try_recv().is_err(),
            "a loss signalled while one is pending is not signalled again"
        );
        drop(connection_lost);
        NatsSubjectIngestorPlan::signal_connection_lost(&lost);
        assert!(
            lost.is_closed(),
            "the instance no longer listens for its end"
        );
    }

    #[nervix_primitives::test]
    async fn credentials_admission_refusal_is_not_an_ingestor_configuration_error() {
        use nervix_execution::{AdmissionError, Executor, MemoryClass};

        let executor = Executor::default();
        let held = executor
            .try_reserve(
                MemoryClass::Credentials,
                executor.memory(MemoryClass::Credentials).capacity_bytes,
            )
            .expect("the fixture occupies the credentials class without allocating its capacity");
        let (lost, _connection_lost) = mpsc::channel(1);
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docker/nats/auth-user.creds"
        );
        let error = NatsSubjectIngestorPlan::client_from_config(
            &executor,
            &[
                entry("max_message_size", "1048576"),
                entry("addr", "nats://127.0.0.1:1"),
                entry("credentials_file", path),
            ],
            lost,
            ingestor_refusals(),
            NatsSubscriptionCapacity::Driver,
            nervix_connector::ClientReceiveStop::default(),
        )
        .await
        .expect_err("no bytes can be read without admission");
        assert!(matches!(
            error.current_context(),
            NatsSubjectIngestorError::ClientPreparation
        ));
        assert!(matches!(
            error.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::BudgetExhausted {
                class: "credentials",
                ..
            })
        ));
        assert!(!format!("{error:#}").contains(path));
        assert_eq!(executor.ordinary_blocking().submitted, 1);
        drop(held);
        assert_eq!(executor.memory(MemoryClass::Credentials).reserved_bytes, 0);
    }

    /// An instance keeps the executor its host handle hands it when it opens, and the client a
    /// resume connects runs its credential work there: the read is one ordinary blocking call on
    /// that executor, and the credentials memory class, which the fixture holds full, refuses the
    /// bytes it read.
    #[nervix_primitives::test]
    async fn an_instance_runs_its_credential_work_on_the_executor_its_host_handle_hands_over() {
        use nervix_execution::{AdmissionError, Executor, MemoryClass};

        let executor = Executor::default();
        let held = executor
            .try_reserve(
                MemoryClass::Credentials,
                executor.memory(MemoryClass::Credentials).capacity_bytes,
            )
            .expect("the fixture occupies the credentials class without allocating its capacity");
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docker/nats/auth-user.creds"
        );
        let plan = NatsSubjectIngestorPlan::new(
            vec![
                entry("max_message_size", "1048576"),
                entry("addr", "nats://127.0.0.1:1"),
                entry("credentials_file", path),
            ],
            NatsSubjectName::try_from("events".to_string()).expect("a valid subject"),
            NatsQueueGroupName::try_from("members".to_string()).expect("a valid queue group"),
        );
        let host = FakeIngestorHost::on(executor.clone()).host();
        let mut ingestor = NatsSubjectIngestor::open(plan, &host, 0)
            .await
            .expect("opening a NATS ingestor does not connect");

        let error = ingestor
            .resume(&host)
            .await
            .expect_err("no bytes can be read without admission");

        assert!(matches!(
            error.current_context(),
            IngestorError::Resume { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert!(matches!(
            error.downcast_ref::<NatsSubjectIngestorError>(),
            Some(NatsSubjectIngestorError::ClientPreparation)
        ));
        assert!(matches!(
            error.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::BudgetExhausted {
                class: "credentials",
                ..
            })
        ));
        assert_eq!(executor.ordinary_blocking().submitted, 1);
        drop(held);
        assert_eq!(executor.memory(MemoryClass::Credentials).reserved_bytes, 0);
    }

    #[nervix_primitives::test]
    async fn client_configuration_failures_keep_typed_context() {
        let (lost, _connection_lost) = mpsc::channel(PENDING_LOSS_SIGNALS);
        let error = NatsSubjectIngestorPlan::client_from_config(
            &nervix_execution::Executor::default(),
            &[],
            lost.clone(),
            ingestor_refusals(),
            NatsSubscriptionCapacity::Driver,
            nervix_connector::ClientReceiveStop::default(),
        )
        .await
        .expect_err("a missing NATS address must fail");
        assert!(matches!(
            error.current_context(),
            NatsSubjectIngestorError::ClientConfig
        ));

        let error = NatsSubjectIngestorPlan::client_from_config(
            &nervix_execution::Executor::default(),
            &[
                entry("max_message_size", "1048576"),
                entry("addr", "tls://127.0.0.1:1"),
                entry("tls_cert_file", "client.pem"),
            ],
            lost,
            ingestor_refusals(),
            NatsSubscriptionCapacity::Driver,
            nervix_connector::ClientReceiveStop::default(),
        )
        .await
        .expect_err("a client certificate without a key must fail");
        assert!(matches!(
            error.current_context(),
            NatsSubjectIngestorError::ClientConfig
        ));
        assert!(matches!(
            error.downcast_ref::<nervix_models::ClientConfigSchemaError>(),
            Some(nervix_models::ClientConfigSchemaError::RequiresKey {
                key: "tls_cert_file",
                required: "tls_key_file"
            })
        ));
    }

    /// The production SDK encoder and ordered receive parser preserve every generated pair and
    /// payload through a loopback server, including Unicode, wire folding and retained headers.
    #[test]
    fn bolero_ordered_headers_survive_the_transport_and_retention() {
        use nervix_arbitrary::Entropy;
        use nervix_connector::RetainedIngestHeaders;
        use nervix_primitives::runtime::Builder;

        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the property owns a current-thread runtime");
        bolero::check!()
            .with_iterations(256)
            .with_max_len(64)
            .for_each(|bytes: &[u8]| {
                let mut entropy = Entropy::new(bytes);
                let folded = entropy.flag();
                let count = entropy.byte() % 9;
                let mut written = Vec::new();
                for _ in 0..count {
                    let name =
                        ["first", "second", "First", "third"][usize::from(entropy.byte() % 4)];
                    let name = if entropy.flag() {
                        format!("{name}-{}", "n".repeat(64))
                    } else {
                        name.to_string()
                    };
                    let base = ["alpha", "βeta", "雪", ""][usize::from(entropy.byte() % 4)];
                    let value = if entropy.flag() {
                        format!("\u{2003}{base} ")
                    } else {
                        base.to_string()
                    };
                    written.push((name, value));
                }
                let payload = vec![entropy.byte(), entropy.byte(), entropy.byte()];
                let expected = written
                    .iter()
                    .map(|(name, value)| {
                        let value = if folded {
                            format!("{}  tail-λ", value.trim_start())
                        } else {
                            value.trim().to_string()
                        };
                        (name.clone(), value)
                    })
                    .collect::<Vec<_>>();
                runtime.block_on(async move {
                    timeout(Duration::from_secs(5), async move {
                        let server = ScriptedServer::start().await;
                        let addr = server.addr();
                        let expected_payload = payload.clone();
                        let input = written.clone();
                        let (finish, finished) = oneshot::channel();
                        let script = nervix_primitives::task::spawn(async move {
                            let mut connection = server.accept(1024 * 1024).await;
                            let subscription = connection.expect_subscription().await;
                            let publish = connection.expect_publish().await;
                            let mut encoded = Vec::new();
                            let mut returned = String::new();
                            if !input.is_empty() {
                                encoded.extend_from_slice(b"NATS/1.0\r\n");
                                returned.push_str("NATS/1.0\r\n");
                                for (name, value) in &input {
                                    encoded.extend_from_slice(
                                        format!("{name}: {value}\r\n").as_bytes(),
                                    );
                                    returned.push_str(&format!("{name}: {value}\r\n"));
                                    if folded {
                                        returned.push_str("  tail-λ\r\n");
                                    }
                                }
                                encoded.extend_from_slice(b"\r\n");
                                returned.push_str("\r\n");
                            }
                            encoded.extend_from_slice(&expected_payload);
                            assert_eq!(publish.message, encoded);
                            if input.is_empty() {
                                connection.deliver(&subscription, &expected_payload).await;
                            } else {
                                connection
                                    .deliver_headers(
                                        &subscription,
                                        returned.as_bytes(),
                                        &expected_payload,
                                    )
                                    .await;
                            }
                            finished
                                .await
                                .expect("the property consumed the echoed frame");
                            connection
                        });
                        let (lost, _losses) = mpsc::channel(PENDING_LOSS_SIGNALS);
                        let client = NatsSubjectIngestorPlan::client_from_config(
                            &nervix_execution::Executor::default(),
                            &[entry("max_message_size", "1048576"), entry("addr", &addr)],
                            lost,
                            ingestor_refusals(),
                            NatsSubscriptionCapacity::Driver,
                            nervix_connector::ClientReceiveStop::default(),
                        )
                        .await
                        .expect("the ingestor selects ordered transport headers");
                        let mut subscription = client
                            .subscribe("events")
                            .await
                            .expect("the property subscribes");
                        client.flush().await.expect("the subscription is written");
                        client
                            .publish_with_headers(
                                "events",
                                crate::subject::NatsSubjectEmitter::header_map(written),
                                payload.clone().into(),
                            )
                            .await
                            .expect("the bounded publication fits the server");
                        let message = match subscription.next().await {
                            Some(message) => message,
                            None => {
                                let _ = finish.send(());
                                script
                                    .await
                                    .expect("the server's original failure is reported");
                                panic!("the echoed message arrives");
                            }
                        };
                        assert_eq!(message.payload.as_ref(), payload);
                        let headers = NatsMessageHeaders::new(message);
                        let retained = RetainedIngestHeaders::capture(&headers);
                        drop(headers);
                        let mut actual = Vec::new();
                        retained.visit(&mut |name, value| {
                            actual.push((name.to_string(), value.to_string()))
                        });
                        assert_eq!(actual, expected);
                        subscription
                            .unsubscribe()
                            .await
                            .expect("the property ends its subscription");
                        client.flush().await.expect("the unsubscription is written");
                        finish
                            .send(())
                            .expect("the server waits for the property to finish");
                        let _connection = script.await.expect("the server completes its script");
                    })
                    .await
                    .expect("one bounded transport case completes");
                });
            });
    }

    #[test]
    fn every_header_value_is_visited_under_its_name() {
        let mut header_map = async_nats::HeaderMap::new();
        header_map.append("trace", "a");
        header_map.append("trace", "b");
        let headers = NatsMessageHeaders {
            message: NatsMessage {
                subject: "events".into(),
                reply: None,
                payload: bytes::Bytes::new(),
                headers: Some(header_map),
                status: None,
                description: None,
                length: 0,
            },
        };
        let mut visited = Vec::new();
        headers.visit(&mut |name, value| visited.push(format!("{name}={value}")));
        assert_eq!(visited, vec!["trace=a", "trace=b"]);
    }

    /// Both NATS entities retain every pair in its written position and match names exactly.
    #[test]
    fn written_headers_read_back_in_their_complete_order() {
        let mut written = Vec::new();
        for (name, value) in [
            ("trace", "a"),
            ("Tenant", "x"),
            ("trace", "b"),
            ("tenant", "y"),
            ("trace", "c"),
        ] {
            written.push((name.to_string(), value.to_string()));
        }
        let headers = NatsMessageHeaders {
            message: NatsMessage {
                subject: "events".into(),
                reply: None,
                payload: bytes::Bytes::new(),
                headers: Some(crate::subject::NatsSubjectEmitter::header_map(
                    written.clone(),
                )),
                status: None,
                description: None,
                length: 0,
            },
        };
        let mut visited: Vec<(String, String)> = Vec::new();
        headers.visit(&mut |name, value| visited.push((name.to_string(), value.to_string())));

        assert_eq!(visited, written);
    }

    #[nervix_primitives::test]
    async fn drain_before_suspend_delivers_messages_pushed_before_unsub() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let (allow_drain, drain_allowed) = oneshot::channel::<()>();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let subscription = connection.expect_subscription().await;
            connection.answer_ping().await;
            // Deliver two messages into the client buffer before drain sends UNSUB + PING.
            connection.deliver(&subscription, b"first").await;
            connection.deliver(&subscription, b"second").await;
            allow_drain
                .send(())
                .expect("the test waits for both pre-unsub deliveries");
            // Answer the PING sent by subscriber.drain() after UNSUB so the stream ends cleanly.
            connection.expect_unsub_and_answer_ping(&subscription).await;
        });
        let plan = NatsSubjectIngestorPlan::new(
            vec![entry("addr", &addr), entry("max_message_size", "1048576")],
            "orders.created".parse().expect("valid subject"),
            "workers".parse().expect("valid queue group"),
        );
        let host = host();
        let mut ingestor = NatsSubjectIngestor::open(plan, &host, 0)
            .await
            .expect("ingestor opens");
        assert!(matches!(
            ingestor.resume(&host).await.expect("ingestor resumes"),
            IngestorResume::Ready
        ));
        drain_allowed.await.expect("server delivered both messages");
        let drained = timeout(
            OBSERVATION_BOUND,
            ingestor.drain_before_suspend(IngestorSuspendDrain::LeaveSubscription),
        )
        .await
        .expect("drain completes within bound")
        .expect("drain succeeds");
        let payloads: Vec<&[u8]> = drained.iter().map(IngestorMessage::payload).collect();
        assert_eq!(payloads, vec![b"first".as_slice(), b"second".as_slice()]);
        assert!(ingestor.needs_resume());
        script.await.expect("scripted server completes");
    }
}
