//! Scripted broker and paced ingestor fixtures and contract-level observations.
//!
//! Layer: test harness.
//! - **Owns.** Queued and channel input, typed metadata, lifecycle scripts, the scripted use of the
//!   host handle an instance is opened, resumed and read with, the domain offsets it commits what
//!   it acknowledges to, and transport observations.
//! - **Depends on.** The connector contract, vocabulary and selected execution primitives.
//! - **Must not know.** Runtime intake adapters, graph planning, real drivers or ACK trees.

use std::{
    collections::{BTreeMap, VecDeque},
    future,
};

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::*;
use nervix_models::Timestamp;
use nervix_primitives::sync::{
    Arc, Notify,
    blocking::{self, Mutex},
    mpsc, watch,
};

use crate::ProvisionedTopic;

/// Which intake the loop asked the host for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedIntake {
    Unacknowledged,
    Acknowledged,
}

#[derive(Default)]
pub struct IngestorObservations {
    /// Every resume, replay and poll in the order the loop performed them.
    pub sequence: Vec<&'static str>,
    /// Replays the host still has to deliver, as a quiesce buffer would.
    pub pending_replays: usize,
    pub requests: Vec<IngestorBatchRequest>,
    /// The position of every message a read returned, in the order they were read.
    pub read: Vec<u64>,
    pub intake: Vec<(RecordedIntake, usize)>,
    pub acknowledged: Vec<Vec<u64>>,
    pub rejected: Vec<Vec<u64>>,
    pub returned: Vec<Vec<u64>>,
    pub rejection_notice: Option<Arc<Notify>>,
    pub return_notice: Option<Arc<Notify>>,
    pub unconfirmed_stops: Vec<usize>,
    pub poll_errors: Vec<String>,
    /// The back-off hint each failed poll in `poll_errors` carried, in the same order.
    pub poll_error_hints: Vec<Option<BackoffHint>>,
    /// Every paced poll: the beat it was scheduled for and the instant it was performed at.
    pub paced_polls: Vec<(Timestamp, nervix_primitives::time::Instant)>,
    pub reported_errors: Vec<String>,
    pub ack_waits: usize,
    pub ack_outcomes: VecDeque<IngestorAcknowledgementOutcome>,
    pub resumes: usize,
    pub suspends: usize,
    pub closes: usize,
    pub flushes: usize,
    pub quiesce_waits: usize,
    pub suspension_waits: usize,
    pub transient_clears: usize,
    pub ready: usize,
    pub unready: usize,
}

/// An owned transport message, including the typed metadata and headers its transport carries.
#[derive(Clone)]
pub struct FakeMessage {
    pub position: u64,
    pub payload: Vec<u8>,
    pub transport: MessageTransport,
}

/// What a message carries beside its payload, shaped as one real entity's messages are, so a host
/// test exercises the metadata and position that entity declares.
#[derive(Clone)]
pub enum MessageTransport {
    /// Headers alone, as an entity that declares no metadata field carries.
    Headers(RetainedIngestHeaders),
    Kafka {
        topic: String,
        partition: i32,
        offset: i64,
        headers: RetainedIngestHeaders,
    },
    Syslog {
        peer_addr: std::net::SocketAddr,
    },
    Websockets {
        frame_type: nervix_models::WebsocketsFrameType,
        headers: Arc<RetainedIngestHeaders>,
    },
}

impl FakeMessage {
    pub fn new(position: u64, payload: Vec<u8>) -> Self {
        Self {
            position,
            payload,
            transport: MessageTransport::Headers(RetainedIngestHeaders::none()),
        }
    }
}

impl IngestMessageHeaders for FakeMessage {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        match &self.transport {
            MessageTransport::Headers(headers) | MessageTransport::Kafka { headers, .. } => {
                headers.visit(visit)
            }
            MessageTransport::Websockets { headers, .. } => headers.visit(visit),
            MessageTransport::Syslog { .. } => {}
        }
    }
}

/// The values of the metadata the transport's entity declares, in its order, as the real
/// connector of that entity hands them over.
impl IngestMessageMetadata for FakeMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        match &self.transport {
            MessageTransport::Headers(_) => {}
            MessageTransport::Kafka {
                topic,
                partition,
                offset,
                ..
            } => {
                values.string(topic);
                values.i32(*partition);
                values.i64(*offset);
            }
            MessageTransport::Syslog { peer_addr } => values.rendered(peer_addr),
            MessageTransport::Websockets { frame_type, .. } => values.string(frame_type.as_ref()),
        }
    }
}

impl IngestorMessage for FakeMessage {
    type Position = u64;
    fn payload(&self) -> &[u8] {
        &self.payload
    }
    fn position(&self) -> &Self::Position {
        &self.position
    }
    fn headers(&self) -> &dyn IngestMessageHeaders {
        self
    }
    fn metadata(&self) -> IngestMetadataRow<'_> {
        let (headers, position) = match &self.transport {
            MessageTransport::Headers(_) => (IngestRowHeaders::Borrowed(self), None),
            MessageTransport::Kafka {
                topic,
                partition,
                offset,
                ..
            } => (
                IngestRowHeaders::Borrowed(self),
                Some(IngestTransportPosition::Kafka {
                    topic,
                    partition: *partition,
                    offset: *offset,
                }),
            ),
            MessageTransport::Syslog { peer_addr } => (
                IngestRowHeaders::NONE,
                Some(IngestTransportPosition::Syslog { peer: *peer_addr }),
            ),
            MessageTransport::Websockets { headers, .. } => {
                (IngestRowHeaders::Shared(headers), None)
            }
        };
        IngestMetadataRow {
            fields: self,
            headers,
            position,
        }
    }
}

/// The partition of its domain's offsets a scripted instance commits what it acknowledges to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeOffsetPartition {
    pub topic: String,
    pub partition: i32,
}

impl FakeOffsetPartition {
    /// The next offset of this partition once the message at `position` is acknowledged.
    fn after(&self, position: u64) -> DomainOffsetPosition {
        let next = position
            .checked_add(1)
            .assured("the scripted positions are small");
        DomainOffsetPosition {
            topic: self.topic.clone(),
            partition: self.partition,
            offset: i64::try_from(next).assured("the scripted positions are small"),
        }
    }
}

pub struct FakeIngestor {
    pub input: IngestorInput,
    pub suspend_results: VecDeque<IngestorResult<()>>,
    pub close_results: VecDeque<IngestorResult<()>>,
    pub polls: VecDeque<IngestorResult<IngestorPoll>>,
    pub acknowledge_results: VecDeque<IngestorResult<()>>,
    pub stop_after_poll: Option<watch::Sender<bool>>,
    reading: bool,
    pub resume_required: bool,
    pub resume_results: VecDeque<IngestorResult<IngestorResume>>,
    /// Reads that fail before reading any input.
    pub failed_reads_left: usize,
    /// Whether a failed read or poll loses the transport, so the instance needs a resume.
    pub failure_loses_transport: bool,
    transport_lost: bool,
    pub reject_failures_left: usize,
    pub replay_rejected: bool,
    pub return_failures_left: usize,
    pub replay_returned: bool,
    /// Replays each resume leaves pending, as a quiesce released during it would.
    pub replays_pending_after_resume: usize,
    pub resume_gate: Option<Arc<Notify>>,
    /// When set, the instance decodes each message it took off its channel on its loop's own task,
    /// as a connector does that turns a whole answer into messages in one step. The task blocks
    /// there and notices nothing else until the script ends that decoding through this channel.
    pub decoding: Option<blocking::mpsc::Receiver<()>>,
    topic: Option<ProvisionedTopic>,
    /// When set, the instance publishes its failed resumes and reads as its transient status
    /// through its host handle, announcing this retry, and withdraws the status once a resume
    /// succeeds, as a connector that reports its own connection does.
    pub status_retry: Option<std::time::Duration>,
    /// When set, the instance commits each position it acknowledges to this partition of its
    /// domain's offsets, through the handle it was opened with, as a connector whose domain keeps
    /// its positions does.
    pub offset_partition: Option<FakeOffsetPartition>,
    /// The handle the instance was opened with, which it keeps for as long as it lives.
    host: Option<IngestorHost>,
    pub observations: Arc<Mutex<IngestorObservations>>,
}

impl ConnectorDeclarations for FakeIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames =
        nervix_models::defined_names(nervix_models::ConnectorKind::Kafka);
}

#[async_trait]
impl IngestorConnector for FakeIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic);

    type Plan = FakeIngestorPlan;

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
            let opened = match plan.instances.lock().remove(&instance_index) {
                Some(result) => result,
                None => Err(Report::new(IngestorError::Open { connector: "fake" })),
            };
            let mut instance = opened?;
            instance.host = Some(host.clone());
            Ok(instance)
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.transport_lost
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "The test harness records the resume before entering its scripted readiness \
                      gate",
            key = "one scripted ingestor observation log",
            bound = "one synchronous resume observation; guards end before any await"
        )
    )]
    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        {
            let mut observations = self.observations.lock();
            observations.resumes += 1;
            observations.sequence.push("resume");
            observations.pending_replays = observations
                .pending_replays
                .checked_add(self.replays_pending_after_resume)
                .verified("the test leaves at most a few replays pending");
        }
        if let Some(started) = self.resume_gate.as_ref() {
            started.notify_one();
            future::pending::<()>().await;
        }
        let resumed = match self.resume_results.pop_front() {
            Some(result) => result,
            None => Ok(IngestorResume::Ready),
        };
        if let Ok(IngestorResume::Ready) = resumed {
            self.transport_lost = false;
        }
        if let Some(retry) = self.status_retry {
            match &resumed {
                Ok(IngestorResume::Ready) => host.clear_transient_error(),
                // A wait an announcement of the host ends has no retry to announce.
                Ok(IngestorResume::Waiting { .. }) => {}
                Err(error) => host.record_transient_error(format!("{error:#}"), retry),
            }
        }
        resumed
    }

    fn verify_entity<'a>(&'a mut self, _host: &'a IngestorHost) -> Option<EntityVerification<'a>> {
        let topic = self.topic.as_ref()?;
        Some(Box::pin(async move { topic.verify() }))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "The test harness records the suspended instance after checking its read \
                      ownership",
            key = "one scripted ingestor observation log",
            bound = "one synchronous suspension-counter update; guards end before any await"
        )
    )]
    async fn suspend(&mut self) -> IngestorResult<()> {
        assert!(
            !self.reading,
            "the host suspended an ingestor after dropping its read in flight"
        );
        self.observations.lock().suspends += 1;
        match self.suspend_results.pop_front() {
            Some(result) => result,
            None => Ok(()),
        }
    }

    async fn close(&mut self) -> IngestorResult<()> {
        assert!(
            !self.reading,
            "the host closed an ingestor after dropping its read in flight"
        );
        self.observations.lock().closes += 1;
        match self.close_results.pop_front() {
            Some(result) => result,
            None => Ok(()),
        }
    }
}

#[async_trait]
impl BrokerIngestorConnector for FakeIngestor {
    type Message = FakeMessage;
    type Position = u64;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "The test harness records the read request before waiting for input or \
                      cancellation, and what the read returned",
            key = "one scripted ingestor observation log",
            bound = "one synchronous request observation and one of the batch a read returned; \
                     guards end before any await"
        )
    )]
    async fn next_batch(
        &mut self,
        host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        {
            let mut observations = self.observations.lock();
            observations.requests.push(request);
            observations.sequence.push("next_batch");
        }
        if self.failed_reads_left > 0 {
            self.failed_reads_left -= 1;
            if self.failure_loses_transport {
                self.transport_lost = true;
            }
            let failure = Report::new(IngestorError::Read { connector: "fake" });
            if let Some(retry) = self.status_retry {
                host.record_transient_error(format!("{failure:#}"), retry);
            }
            return Err(failure);
        }
        if self.resume_required {
            self.resume_required = false;
            return Ok(IngestorBatch::ResumeRequired);
        }
        assert!(
            !self.reading,
            "the host dropped a read in flight before starting another"
        );
        self.reading = true;
        let batch = match &mut self.input {
            IngestorInput::Queued(messages) => {
                if messages.is_empty() {
                    IngestorBatch::Closed
                } else {
                    let count = messages.len().min(request.max_messages.get());
                    IngestorBatch::Messages(messages.drain(..count).collect())
                }
            }
            IngestorInput::Channel(messages) => {
                match cancellation.unless_cancelled(messages.recv()).await {
                    Some(Some(message)) => {
                        let mut gathered = vec![message];
                        while gathered.len() < request.max_messages.get() {
                            match messages.try_recv() {
                                Ok(next) => gathered.push(next),
                                Err(_) => break,
                            }
                        }
                        self.decode();
                        IngestorBatch::Messages(gathered)
                    }
                    Some(None) => IngestorBatch::Closed,
                    None => IngestorBatch::Interrupted {
                        gathered: Vec::new(),
                    },
                }
            }
        };
        if let IngestorBatch::Messages(messages) = &batch {
            let read = messages.iter().map(|message| message.position);
            self.observations.lock().read.extend(read);
        }
        self.reading = false;
        Ok(batch)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "The test harness records exactly the transport positions the host asks to \
                      acknowledge",
            key = "one scripted ingestor observation log",
            bound = "one synchronous copy of the caller-owned position slice; guards end before \
                     any await"
        )
    )]
    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.observations
            .lock()
            .acknowledged
            .push(positions.to_vec());
        if let Some(scripted) = self.acknowledge_results.pop_front() {
            scripted?;
        }
        let Some(partition) = &self.offset_partition else {
            return Ok(());
        };
        let offsets = self
            .host()
            .domain_offsets()
            .change_context(IngestorError::Acknowledge { connector: "fake" })?;
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            offsets
                .commit(partition.after(*position))
                .await
                .change_context(IngestorError::Acknowledge { connector: "fake" })?;
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "The test harness records exactly the positions before its scripted \
                      rejection or replay",
            key = "one scripted ingestor observation log",
            bound = "one synchronous copy of the caller-owned position slice; guards end before \
                     any await"
        )
    )]
    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let notice = {
            let mut record = self.observations.lock();
            record.rejected.push(positions.to_vec());
            record.rejection_notice.clone()
        };
        if let Some(notice) = notice {
            notice.notify_one();
        }
        if self.reject_failures_left > 0 {
            self.reject_failures_left -= 1;
            return Err(Report::new(IngestorError::Reject { connector: "fake" }));
        }
        if self.replay_rejected {
            for position in positions.iter().rev() {
                let IngestorInput::Queued(messages) = &mut self.input else {
                    panic!("replay is scripted only for a queued ingestor");
                };
                messages.push_front(FakeMessage::new(
                    *position,
                    vec![u8::try_from(*position).verified("the test positions are all below 256")],
                ));
            }
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "The test harness records returned positions before its scripted replay",
            key = "one scripted ingestor observation log",
            bound = "one synchronous copy of the caller-owned position slice; guards end before \
                     any await"
        )
    )]
    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let notice = {
            let mut record = self.observations.lock();
            record.returned.push(positions.to_vec());
            record.sequence.push("return_positions");
            record.return_notice.clone()
        };
        if let Some(notice) = notice {
            notice.notify_one();
        }
        if self.return_failures_left > 0 {
            self.return_failures_left -= 1;
            return Err(Report::new(IngestorError::Return { connector: "fake" }));
        }
        if self.replay_returned {
            for position in positions.iter().rev() {
                let IngestorInput::Queued(messages) = &mut self.input else {
                    panic!("replay is scripted only for a queued ingestor");
                };
                messages.push_front(FakeMessage::new(
                    *position,
                    vec![u8::try_from(*position).verified("the test positions are all below 256")],
                ));
            }
        }
        Ok(())
    }
}

/// A closed queue ends immediately; a channel remains open until its sender drops or the host cancels.
pub enum IngestorInput {
    Queued(VecDeque<FakeMessage>),
    Channel(mpsc::Receiver<FakeMessage>),
}

/// Each configured instance is opened exactly once, including a scripted open refusal.
#[derive(Clone)]
pub struct FakeIngestorPlan {
    instances: Arc<Mutex<BTreeMap<u64, IngestorResult<FakeIngestor>>>>,
}

impl FakeIngestorPlan {
    pub fn new(instances: BTreeMap<u64, IngestorResult<FakeIngestor>>) -> Self {
        Self {
            instances: Arc::new(Mutex::new(instances)),
        }
    }
}

impl FakeIngestor {
    pub fn empty(observations: Arc<Mutex<IngestorObservations>>) -> Self {
        Self {
            input: IngestorInput::Queued(VecDeque::new()),
            suspend_results: VecDeque::new(),
            close_results: VecDeque::new(),
            polls: VecDeque::new(),
            acknowledge_results: VecDeque::new(),
            stop_after_poll: None,
            reading: false,
            resume_required: false,
            resume_results: VecDeque::new(),
            failed_reads_left: 0,
            failure_loses_transport: false,
            transport_lost: false,
            reject_failures_left: 0,
            replay_rejected: false,
            return_failures_left: 0,
            replay_returned: false,
            replays_pending_after_resume: 0,
            resume_gate: None,
            decoding: None,
            topic: None,
            status_retry: None,
            offset_partition: None,
            host: None,
            observations,
        }
    }

    pub fn with_provisioned_topic(mut self, topic: ProvisionedTopic) -> Self {
        self.topic = Some(topic);
        self
    }

    /// The handle this instance was opened with.
    pub fn host(&self) -> &IngestorHost {
        self.host
            .as_ref()
            .assured("an instance keeps the handle its host opened it with")
    }

    pub fn new(messages: mpsc::Receiver<FakeMessage>) -> Self {
        let mut connector = Self::empty(Arc::new(Mutex::new(IngestorObservations::default())));
        connector.input = IngestorInput::Channel(messages);
        connector
    }

    /// Decodes one message it took off its channel, for as long as the script says.
    fn decode(&self) {
        if let Some(decoding) = &self.decoding {
            decoding
                .recv()
                .assured("a script that holds a decoding ends it before it drops its sender");
        }
    }

    pub fn queued(&mut self) -> &mut VecDeque<FakeMessage> {
        match &mut self.input {
            IngestorInput::Queued(messages) => messages,
            IngestorInput::Channel(_) => panic!("this fixture reads from a channel"),
        }
    }
}

#[async_trait]
impl PacedIngestorConnector for FakeIngestor {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "The test harness records each paced poll's beat and the instant it ran \
                      before answering it",
            key = "one scripted ingestor observation log",
            bound = "one synchronous poll observation; guards end before any await"
        )
    )]
    async fn poll(
        &mut self,
        host: &IngestorHost,
        scheduled_at: Timestamp,
    ) -> IngestorResult<IngestorPoll> {
        self.observations
            .lock()
            .paced_polls
            .push((scheduled_at, nervix_primitives::time::Instant::now()));
        if let Some(shutdown) = &self.stop_after_poll {
            shutdown.send_replace(true);
        }
        if let Some(poll) = self.polls.pop_front() {
            if poll.is_err() && self.failure_loses_transport {
                self.transport_lost = true;
            }
            if let Some(retry) = self.status_retry
                && let Err(error) = &poll
            {
                host.record_transient_error(format!("{error:#}"), retry);
            }
            return poll;
        }
        let message = match &mut self.input {
            IngestorInput::Queued(messages) => messages
                .pop_front()
                .assured("the fixture scripts every paced poll"),
            // A poll can start after a check asks the loop to stop and before the loop sees it, so a
            // check keeps the sender until the loop has ended, not only until it asks.
            IngestorInput::Channel(messages) => {
                let message = messages
                    .recv()
                    .await
                    .assured("the check keeps its payload sender until its loop ends");
                self.decode();
                message
            }
        };
        let headers = RetainedIngestHeaders::capture(&message);
        let metadata = RetainedIngestMetadata::capture(&message);
        Ok(IngestorPoll {
            answer: IngestorPollAnswer::Messages(vec![IngestorPollMessage {
                payload: message.payload,
                headers,
                metadata,
            }]),
            undecodable: Vec::new(),
            dropped_header_values: 0,
            observed_at: scheduled_at,
        })
    }
}
