//! Client ingestors on the node that executes them.
//!
//! Layer: data plane.
//!
//! - **Owns.** The producers attached to each client ingestor this node executes, the batches they
//!   queued, their fair admission into the ingestor's one acknowledgement window, the ACK root of
//!   every admitted batch and its terminal outcome, the admission state producers are told, the
//!   end of their attachments, and the node's byte budget for producer payloads.
//! - **Depends on.** Typed client ingestor plans, the ingestor's bound routes and quiesce control,
//!   the ingest group executor, ACK roots, and Arrow body decoding.
//! - **Must not know.** Sessions, the session or interconnect wire, Plexus, or how a producer
//!   reached this node.
//!
//! Each client ingestor this node executes has one endpoint task. It owns every attachment, the
//! batches each queued, the round-robin order among them, and how many admitted batches still
//! await their acknowledgement, which it awaits itself. Nothing else mutates that state, so nothing
//! locks it: producers, request intake, the quiesce watch and lifecycle changes all reach it
//! through its command channel, in the order they sent their commands.
//!
//! The endpoint task outlives one execution of its ingestor. An alteration that restarts the
//! ingestor without changing its endpoint contract finds the same producers attached once the new
//! execution is installed; one that changes the contract, a new domain generation, and the end of
//! the ingestor on this node all end the attachments with the reason that applies.
//!
//! One execution admits one batch at a time through the connector's request intake, which validates the
//! batch, gives it one tracked ACK root, and dispatches it through the ingestor's filter and
//! routes. The window bounds how many admitted batches may await their acknowledgement across
//! every producer, so attaching another producer never widens it.
//!
//! An ingestor that writes `RATE LIMIT` gives its execution one allowance, which the admission
//! intake owns and charges for every batch before decoding it, whichever producer sent it. A batch
//! the allowance has no room for waits in intake, the batches behind it wait in the endpoint's
//! queue, and producers are told admission is open throughout, since sending again would not help.
//! A batch no allowance can ever admit is answered `processing_failed` with cause `rejected`.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "client source attachment creation and ending manage its exact producer lifetime"
    )
)]

use std::num::NonZeroU32;

use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::FuturesUnordered};
use indexmap::IndexMap;
use nervix_connector::{
    IngestMetadataRow, IngestorConnector, IngestorHost, IngestorResult,
    physical_time::actual_utc_now,
};
use nervix_models::{
    ClientAttachmentId, ClientEndpointContract, ClientOutcomeUncertainty, ClientProcessingFailure,
    ClientProducerAdmission, ClientProducerDescription, ClientProducerEndReason,
    ClientProducerGrant, ClientProducerLimits, ClientProducerPolicy, ClientProducerRefusal,
    ClientSubmissionOutcome, ClientSubmissionRefusal, IngestorEntityKind, SchemaField, UserName,
};
use nervix_primitives::{sync::atomic::AtomicU64, time::uuid_v7};

use super::{
    ingestors::connector::{
        IngestorInstance, RuntimeIngestorHostSpec, StartedIngestor, until_stopped,
    },
    *,
};
use crate::runtime_schema::{ClientBatchLimits, IpcMessages};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one retained client intake job applies backpressure before another is accepted"
    )
)]
const CLIENT_INTAKE_JOB_CAPACITY: usize = 1;

/// The most bytes of a failure's description a producer is told, so an outcome stays one small
/// frame whatever failed downstream.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a producer outcome keeps its diagnostic detail within one small response frame"
    )
)]
const MAX_OUTCOME_DETAIL_BYTES: usize = 1024;

/// The identity the serving side of a producer gave one submitted batch, echoed in its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ClientSubmissionId(NonZeroU64);

impl ClientSubmissionId {
    pub(crate) const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    pub(crate) const fn get(self) -> NonZeroU64 {
        self.0
    }
}

/// What a producer asks the node executing a client ingestor for.
pub(crate) struct ClientProducerOpenRequest {
    pub(crate) user: UserName,
    pub(crate) domain: DomainName,
    pub(crate) ingestor: IngestorName,
    pub(crate) expected_fields: Vec<SchemaField>,
    pub(crate) limits: ClientProducerLimits,
    /// The largest payload one submission can carry to this node, which the serving session's
    /// frame decides.
    pub(crate) max_batch_bytes: NonZeroU64,
    /// Whether this node retains the payloads for another node's session, which then charges each
    /// of them to this node's memory under the credit this node granted for it.
    pub(crate) retention: ClientProducerRetention,
}

/// Where the payloads of a producer are retained while they are outstanding.
#[derive(Debug)]
pub(crate) enum ClientProducerRetention {
    /// The producer's session is on this node, which charged each batch to its memory under the
    /// credit it granted before the client sent the batch.
    Local,
    /// The producer's session is on another node, which forwards its payloads here. The endpoint
    /// admits none of them before that node cleared it: it names each batch whose turn has come
    /// on `clearance_requests`, and the clearance returns through the producer's handle.
    Forwarded {
        clearance_requests: mpsc::UnboundedSender<ClientSubmissionId>,
    },
}

/// An opened producer: what it was told, the handle it submits through, and the events that
/// answer it.
pub(crate) struct OpenedClientProducer {
    pub(crate) description: ClientProducerDescription,
    pub(crate) handle: ClientProducerHandle,
    pub(crate) events: ClientProducerEvents,
}

/// What reaches a producer from the endpoint it is attached to.
///
/// `outcomes` carries one outcome for every batch the producer submitted and, once the endpoint
/// ends the attachment, its reason as the last event. It is bounded by the producer's granted
/// batches plus that one end. It closes once the endpoint has released the attachment, so a
/// producer that closed learns its release when every outcome before it has been read.
/// `admission` holds the newest admission state; changes in between are coalesced.
pub(crate) struct ClientProducerEvents {
    pub(crate) outcomes: mpsc::UnboundedReceiver<ClientProducerEvent>,
    pub(crate) admission: watch::Receiver<ClientProducerAdmission>,
}

/// One event about an attached producer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClientProducerEvent {
    /// The terminal outcome of one submitted batch, with a bounded, non-sensitive description of a
    /// refusal or failure.
    Outcome {
        submission: ClientSubmissionId,
        outcome: ClientSubmissionOutcome,
        detail: Option<String>,
    },
    /// The endpoint ended the attachment. Nothing about it follows.
    Ended(ClientProducerEndReason),
}

/// The handle a producer's serving side submits through. Dropping it detaches the producer
/// without answering what it still has outstanding; admitted work continues in the graph.
pub(crate) struct ClientProducerHandle {
    commands: mpsc::UnboundedSender<EndpointCommand>,
    attachment: ClientAttachmentId,
    detached: bool,
}

impl ClientProducerHandle {
    /// Hands one batch to the endpoint, which answers it with exactly one outcome.
    pub(crate) fn submit(&self, submission: ClientSubmissionId, body: Bytes) {
        let command = EndpointCommand::Submit {
            attachment: self.attachment,
            submission,
            body,
        };
        // An endpoint that ended already told the producer so, and that end answers the batch.
        self.commands
            .send(command)
            .means_shutdown("client ingestor endpoint");
    }

    /// Clears one batch of a forwarded producer for admission: the node that serves the producer
    /// has recorded that the batch may now be admitted. A batch the endpoint already refused, or a
    /// producer that already ended, ignores it.
    pub(crate) fn clear(&self, submission: ClientSubmissionId) {
        let command = EndpointCommand::Clear {
            attachment: self.attachment,
            submission,
        };
        self.commands
            .send(command)
            .means_shutdown("client ingestor endpoint");
    }

    /// Stops admission for this producer. The endpoint refuses the batches it has not admitted
    /// yet, answers each admitted one once its acknowledgement resolves, and then releases the
    /// producer, which closes its outcomes after the last of those answers.
    pub(crate) fn close(mut self) {
        let command = EndpointCommand::Close {
            attachment: self.attachment,
        };
        self.detached = true;
        // An endpoint that ended already ended this producer too, and closed its outcomes.
        self.commands
            .send(command)
            .means_shutdown("client ingestor endpoint");
    }
}

impl Drop for ClientProducerHandle {
    fn drop(&mut self) {
        if self.detached {
            return;
        }
        let command = EndpointCommand::Detach {
            attachment: self.attachment,
        };
        self.commands
            .send(command)
            .means_shutdown("client ingestor endpoint");
    }
}

/// The endpoint task of one client ingestor on this node, reached through its commands, and the
/// counts it publishes for observation.
pub(in crate::runtime) struct ClientIngestorEndpoint {
    commands: mpsc::UnboundedSender<EndpointCommand>,
    gauges: Arc<PublishedClientGauges>,
}

/// The counts an endpoint task rewrites after every change, so `DESCRIBE` reads them without
/// reaching the task. Each count is exact when written; a reader may see one count of a change
/// before the others.
#[derive(Debug, Default)]
pub(in crate::runtime) struct PublishedClientGauges {
    producers: AtomicU64,
    forwarded_producers: AtomicU64,
    outstanding_batches: AtomicU64,
    outstanding_bytes: AtomicU64,
    admitted_batches: AtomicU64,
}

impl PublishedClientGauges {
    fn publish(&self, gauges: ClientIngestorGauges) {
        self.producers.store(gauges.producers, Ordering::Release);
        self.forwarded_producers
            .store(gauges.forwarded_producers, Ordering::Release);
        self.outstanding_batches
            .store(gauges.outstanding_batches, Ordering::Release);
        self.outstanding_bytes
            .store(gauges.outstanding_bytes, Ordering::Release);
        self.admitted_batches
            .store(gauges.admitted_batches, Ordering::Release);
    }

    fn snapshot(&self) -> ClientIngestorGauges {
        ClientIngestorGauges {
            producers: self.producers.load(Ordering::Acquire),
            forwarded_producers: self.forwarded_producers.load(Ordering::Acquire),
            outstanding_batches: self.outstanding_batches.load(Ordering::Acquire),
            outstanding_bytes: self.outstanding_bytes.load(Ordering::Acquire),
            admitted_batches: self.admitted_batches.load(Ordering::Acquire),
        }
    }
}

/// One running execution of a client ingestor, as its endpoint admits batches into it.
pub(in crate::runtime) struct ClientExecution {
    contract: ClientEndpointContract,
    generation: u64,
    fields: Vec<SchemaField>,
    window: NonZeroUsize,
    policy: ClientProducerPolicy,
    /// The request intake of this execution. It takes one batch at a time.
    jobs: mpsc::Sender<AdmissionJob>,
}

/// The in-server connector's declared input and the execution its producers will attach to.
pub(super) struct ClientProducerConnectorPlan {
    pub(super) plan: ClientIngestorStartPlan,
    pub(super) generation: u64,
}

/// A client producer ingestor opened by the request connector composer.
pub(super) struct ClientProducerConnector(ClientProducerConnectorPlan);

impl IngestorConnector for ClientProducerConnector {
    const KIND: IngestorEntityKind =
        IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer);
    type Plan = ClientProducerConnectorPlan;

    async fn open(
        plan: Self::Plan,
        _host: &IngestorHost,
        _instance_index: u64,
    ) -> IngestorResult<Self> {
        Ok(Self(plan))
    }
}

/// Validates a client request's Arrow data and submits it to the host's request intake.
struct ClientIntake {
    runtime: Runtime,
    request: RequestIntake,
    schema: Arc<CompiledSchema>,
    ack_timeout: Duration,
    /// This execution's allowance admits each batch before decoding it.
    allowance: Option<UnitAllowance>,
    /// The unit's [`IngestorRuntime::cut`], which ends the dispatch of an admitted batch. A batch
    /// that is not admitted yet needs none: any stop leaves it to its producer.
    cut: CancellationToken,
}

/// Whether an execution may admit a batch right now, as its quiesce publication decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained client intake checks each admitted payload against its lifetime"
    )
)]
pub(in crate::runtime) enum ClientIntakeState {
    /// Batches are admitted.
    Open,
    /// A quiesce or memory pressure holds admission; it opens again once released.
    Suspended,
    /// An ownership handoff or shutdown stopped intake for good on this execution.
    Draining,
}

impl ClientIntakeState {
    fn admission(self) -> ClientProducerAdmission {
        match self {
            Self::Open => ClientProducerAdmission::Open,
            Self::Suspended | Self::Draining => ClientProducerAdmission::Suspended,
        }
    }

    /// The refusal a batch arriving in this state receives, or `None` while batches are admitted.
    fn refusal(self) -> Option<ClientSubmissionRefusal> {
        match self {
            Self::Open => None,
            Self::Suspended => Some(ClientSubmissionRefusal::Suspended),
            Self::Draining => Some(ClientSubmissionRefusal::Draining),
        }
    }
}

enum EndpointCommand {
    Attach(AttachCommand),
    Submit {
        attachment: ClientAttachmentId,
        submission: ClientSubmissionId,
        body: Bytes,
    },
    Clear {
        attachment: ClientAttachmentId,
        submission: ClientSubmissionId,
    },
    Close {
        attachment: ClientAttachmentId,
    },
    Detach {
        attachment: ClientAttachmentId,
    },
    Install(Arc<ClientExecution>),
    Uninstall,
    Intake(ClientIntakeState),
    Admission(AdmissionReport),
    End {
        reason: ClientProducerEndReason,
        done: oneshot::Sender<()>,
    },
}

struct AttachCommand {
    user: UserName,
    max_batch_rows: NonZeroU32,
    expected_fields: Vec<SchemaField>,
    limits: ClientProducerLimits,
    max_batch_bytes: NonZeroU64,
    serving: ProducerServing,
    reply: oneshot::Sender<Result<AttachedProducer, ClientProducerRefusal>>,
}

/// How a producer's batches reach the endpoint, which decides how one is admitted.
enum ProducerServing {
    /// The producer's session is on this node. Its batch goes to the worker when its turn comes.
    Local,
    /// Another node serves the producer's session and forwards its batches. When a batch's turn
    /// comes, the endpoint asks that node to clear it and admits it only once it did, so that node
    /// knows which batches may have been admitted if this node is lost.
    Forwarded {
        clearance_requests: mpsc::UnboundedSender<ClientSubmissionId>,
    },
}

struct AttachedProducer {
    description: ClientProducerDescription,
    events: ClientProducerEvents,
}

/// One batch the endpoint hands its admission worker.
struct AdmissionJob {
    user: UserName,
    max_batch_rows: NonZeroU32,
    attachment: ClientAttachmentId,
    submission: ClientSubmissionId,
    body: Bytes,
    max_batch_bytes: NonZeroU64,
}

/// What the admission worker made of one batch.
struct AdmissionReport {
    attachment: ClientAttachmentId,
    submission: ClientSubmissionId,
    result: AdmissionResult,
}

enum AdmissionResult {
    /// The batch entered the graph under this ACK root, whose completion decides its outcome
    /// under the ACK timeout of the execution that admitted it.
    Admitted {
        completion: AckCompletion,
        ack_timeout: Duration,
    },
    /// No row of the batch entered the graph.
    Refused {
        refusal: ClientSubmissionRefusal,
        detail: Option<String>,
    },
    /// An enforced stop ended the dispatch of the admitted batch, so whether any of it entered the
    /// graph is unknown.
    Interrupted,
}

/// A batch an attachment queued and the endpoint has not handed its worker yet.
struct QueuedSubmission {
    submission: ClientSubmissionId,
    body: Bytes,
}

/// One attached producer, as its endpoint task holds it.
struct Attachment {
    /// Shared with admission jobs that may outlive this attachment.
    user: UserName,
    generation: u64,
    contract: ClientEndpointContract,
    grant: ClientProducerGrant,
    queue: VecDeque<QueuedSubmission>,
    /// Batches of a forwarded producer whose turn came, each holding a slot of the window, while
    /// their serving node clears them, in the order the clearances were requested.
    clearing: VecDeque<QueuedSubmission>,
    /// Batches that hold a slot of the window and wait for the worker: a local producer's batch
    /// whose turn came, or a forwarded producer's batch its serving node cleared.
    ready: VecDeque<QueuedSubmission>,
    /// Batches admitted or handed to the worker, not yet answered, with their payload bytes.
    outstanding: HashMap<ClientSubmissionId, u64>,
    /// Payload bytes of every batch the attachment holds.
    held_bytes: u64,
    events: mpsc::UnboundedSender<ClientProducerEvent>,
    admission: watch::Sender<ClientProducerAdmission>,
    /// Set once the producer asked to close; the attachment is released once nothing is
    /// outstanding.
    closing: bool,
    serving: ProducerServing,
}

impl Attachment {
    /// Batches this attachment holds that have not been answered.
    fn held_batches(&self) -> usize {
        let unadmitted = self
            .slotted_batches()
            .checked_add(self.queue.len())
            .assured("every count is bounded by the attachment's granted batches");
        unadmitted
            .checked_add(self.outstanding.len())
            .assured("every count is bounded by the attachment's granted batches")
    }

    /// Batches that hold a slot of the window without having reached the worker: those being
    /// cleared and those ready for the worker.
    fn slotted_batches(&self) -> usize {
        self.clearing
            .len()
            .checked_add(self.ready.len())
            .assured("both counts are bounded by the attachment's granted batches")
    }

    fn is_forwarded(&self) -> bool {
        match self.serving {
            ProducerServing::Local => false,
            ProducerServing::Forwarded { .. } => true,
        }
    }

    /// Makes `batch` outstanding and returns the job that hands it to the worker.
    fn outstanding_job(
        &mut self,
        attachment: ClientAttachmentId,
        batch: QueuedSubmission,
    ) -> AdmissionJob {
        let bytes: u64 = batch.body.len().arch_into();
        self.outstanding.insert(batch.submission, bytes);
        AdmissionJob {
            user: self.user.clone(),
            attachment,
            submission: batch.submission,
            body: batch.body,
            max_batch_bytes: self.grant.max_batch_bytes,
            max_batch_rows: self.grant.max_batch_rows,
        }
    }

    /// Answers one batch, counting its outcome once.
    fn answer(
        &mut self,
        series: &ClientIngestorSeries,
        submission: ClientSubmissionId,
        outcome: ClientSubmissionOutcome,
        detail: Option<String>,
    ) {
        series.count(&outcome);
        let event = ClientProducerEvent::Outcome {
            submission,
            outcome,
            detail,
        };
        // A producer whose serving side is gone learns nothing more about this attachment.
        self.events.send(event).means_peer_left("client producer");
    }

    /// Refuses every batch that has not reached the worker, in the order the producer sent them.
    /// Those ready or being cleared held slots of the window, which the caller releases.
    fn refuse_unadmitted(
        &mut self,
        series: &ClientIngestorSeries,
        refusal: ClientSubmissionRefusal,
    ) {
        // Oldest first: a ready batch took its turn, or was cleared, before any batch still being
        // cleared, and both left the queue before the batches still in it.
        let mut unadmitted = std::mem::take(&mut self.ready);
        unadmitted.append(&mut self.clearing);
        unadmitted.append(&mut self.queue);
        for batch in unadmitted {
            let bytes: u64 = batch.body.len().arch_into();
            self.held_bytes = self
                .held_bytes
                .checked_sub(bytes)
                .verified("a held batch's bytes were added when it was queued");
            self.answer(
                series,
                batch.submission,
                ClientSubmissionOutcome::NotAdmitted(refusal),
                None,
            );
        }
    }

    /// Ends the attachment: every batch that has not reached the worker is refused, every
    /// outstanding one's outcome is unknown, and the reason is the last event.
    fn end(mut self, series: &ClientIngestorSeries, reason: ClientProducerEndReason) {
        self.refuse_unadmitted(series, ClientSubmissionRefusal::ProducerEnded);
        let outstanding = std::mem::take(&mut self.outstanding);
        for submission in outstanding.into_keys() {
            self.answer(
                series,
                submission,
                ClientSubmissionOutcome::OutcomeUnknown(ClientOutcomeUncertainty::Interrupted),
                None,
            );
        }
        self.events
            .send(ClientProducerEvent::Ended(reason))
            .means_peer_left("client producer");
    }
}

/// An attachment an installed execution no longer serves, and why.
struct EndedAttachment {
    attachment: ClientAttachmentId,
    reason: ClientProducerEndReason,
}

/// The batch an endpoint handed its admission worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HandedOffBatch {
    attachment: ClientAttachmentId,
    submission: ClientSubmissionId,
}

/// The state one endpoint task owns.
struct Endpoint {
    domain: DomainName,
    ingestor: IngestorName,
    commands: mpsc::UnboundedReceiver<EndpointCommand>,
    /// The acknowledgement of every admitted batch, awaited by this task among its commands, so
    /// an ending endpoint leaves no task behind.
    acknowledgements: FuturesUnordered<BoxFuture<'static, ResolvedAcknowledgement>>,
    execution: Option<Arc<ClientExecution>>,
    intake: ClientIntakeState,
    attachments: IndexMap<ClientAttachmentId, Attachment, RandomState>,
    /// Where round-robin selection resumes.
    cursor: usize,
    /// Admitted batches still awaiting their acknowledgement, and the batch the worker holds.
    window_used: usize,
    /// The batch handed to the worker and not reported yet.
    in_intake: Option<HandedOffBatch>,
    series: ClientIngestorSeries,
    gauges: Arc<PublishedClientGauges>,
    /// The counts last published, so a command that changes none of them publishes nothing.
    published: ClientIngestorGauges,
}

impl Runtime {
    /// Subscribes to this node's client endpoints starting to execute. Subscribe before reading
    /// [`Self::executes_client_ingestor`] or [`Self::executes_client_emitter`], so a start between
    /// the read and the wait wakes it.
    pub(crate) fn subscribe_client_endpoint_starts(&self) -> watch::Receiver<()> {
        self.inner.client_endpoint_starts.subscribe()
    }

    /// Whether this node executes `ingestor` of `domain` as a client ingestor now, so that a
    /// producer opened on it from now on finds its execution installed.
    pub(crate) fn executes_client_ingestor(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> bool {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        if !self.inner.client_ingestors.contains_key(&key) {
            return false;
        }
        self.inner
            .ingestors
            .contains_key(&DomainNodeUnitRef::single(key))
    }

    /// Attaches one producer to a client ingestor this node executes. Attaching reserves no memory:
    /// each batch is charged under the credit granted for it before its client may send it.
    ///
    /// The refusal names why nothing was attached: an endpoint this node does not run, the expected
    /// schema, or the limits. The serving node checked the domain, the ingestor and its
    /// kind against committed state before the open reached this node, whose installation trails
    /// that state until it has installed its domains again after it started, or the revision the
    /// serving node read. An endpoint this node does not run is therefore only unavailable here:
    /// naming the domain missing or stopped, or the ingestor removed, from this node's installation
    /// would end a restored producer for good while its endpoint is about to start.
    pub(crate) async fn open_client_producer(
        &self,
        request: ClientProducerOpenRequest,
    ) -> Result<OpenedClientProducer, ClientProducerRefusal> {
        let ClientProducerOpenRequest {
            user,
            domain,
            ingestor,
            expected_fields,
            limits,
            max_batch_bytes,
            retention,
        } = request;
        let parameters = self.cluster_parameters();
        if !limits.is_within_bounds()
            || limits.bytes.get() > parameters.client_producer_session_bytes()
        {
            return Err(ClientProducerRefusal::InvalidLimits);
        }
        let key = DomainNodeRef::node_in(domain, ModelKind::Ingestor, ingestor);
        let commands = match self.inner.client_ingestors.get(&key) {
            Some(endpoint) => endpoint.commands.clone(),
            None => return Err(ClientProducerRefusal::EndpointUnavailable),
        };
        let serving = match retention {
            ClientProducerRetention::Local => ProducerServing::Local,
            ClientProducerRetention::Forwarded { clearance_requests } => {
                ProducerServing::Forwarded { clearance_requests }
            }
        };
        let (reply, attached) = oneshot::channel();
        let command = EndpointCommand::Attach(AttachCommand {
            user,
            max_batch_rows: NonZeroU32::new(
                u32::try_from(parameters.client_batch_rows())
                    .assured("the committed row count fits its wire representation"),
            )
            .assured("the committed row count is positive"),
            expected_fields,
            limits,
            max_batch_bytes,
            serving,
            reply,
        });
        if commands.send(command).is_err() {
            return Err(ClientProducerRefusal::EndpointUnavailable);
        }
        let Ok(attached) = attached.await else {
            return Err(ClientProducerRefusal::EndpointUnavailable);
        };
        let AttachedProducer {
            description,
            events,
        } = attached?;
        let handle = ClientProducerHandle {
            commands,
            attachment: description.attachment,
            detached: false,
        };
        Ok(OpenedClientProducer {
            description,
            handle,
            events,
        })
    }

    /// The commands of the endpoint task of a client ingestor, starting the task if this node has
    /// none for it yet.
    fn client_ingestor_endpoint(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> mpsc::UnboundedSender<EndpointCommand> {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        if let Some(endpoint) = self.inner.client_ingestors.get(&key)
            && !endpoint.commands.is_closed()
        {
            return endpoint.commands.clone();
        }
        let (commands, receiver) = mpsc::unbounded_channel();
        let gauges = Arc::new(PublishedClientGauges::default());
        let endpoint = Endpoint {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
            commands: receiver,
            acknowledgements: FuturesUnordered::new(),
            execution: None,
            intake: ClientIntakeState::Suspended,
            attachments: IndexMap::with_hasher(RandomState::default()),
            cursor: 0,
            window_used: 0,
            in_intake: None,
            series: self.inner.metrics.client_ingestor_series(domain, ingestor),
            gauges: gauges.clone(),
            published: ClientIngestorGauges::default(),
        };
        nervix_primitives::task::spawn(endpoint.run());
        self.inner.client_ingestors.insert(
            key,
            ClientIngestorEndpoint {
                commands: commands.clone(),
                gauges,
            },
        );
        commands
    }

    /// The producers attached to a client ingestor's endpoint on this node, or `None` when this
    /// node has no endpoint for it.
    pub(in crate::runtime) fn client_ingestor_gauges(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> Option<ClientIngestorGauges> {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        let endpoint = self.inner.client_ingestors.get(&key)?;
        Some(endpoint.gauges.snapshot())
    }

    /// Tells a client ingestor's endpoint that its execution stopped. Its producers stay attached
    /// until the endpoint learns whether a restart keeps their contract.
    pub(in crate::runtime) fn uninstall_client_execution(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        let Some(endpoint) = self.inner.client_ingestors.get(&key) else {
            return;
        };
        endpoint
            .commands
            .send(EndpointCommand::Uninstall)
            .means_shutdown("client ingestor endpoint");
    }

    /// Ends the endpoints of the client ingestors this node no longer executes, each with the
    /// reason that applies, once every ingestor this node should run has been started.
    pub(crate) async fn reconcile_client_ingestor_endpoints(
        &self,
        local_node_id: &ClusterNodeName,
    ) {
        let keys = self
            .inner
            .client_ingestors
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            if self
                .inner
                .ingestors
                .contains_key(&DomainNodeUnitRef::single(key.clone()))
            {
                continue;
            }
            let Some(reason) = self.client_endpoint_end_reason(&key, local_node_id) else {
                continue;
            };
            self.end_client_ingestor_endpoint(&key, reason).await;
        }
    }

    /// Ends every client ingestor endpoint on this node, as the node shuts down.
    pub(in crate::runtime) async fn end_client_ingestor_endpoints(
        &self,
        reason: ClientProducerEndReason,
    ) {
        let keys = self
            .inner
            .client_ingestors
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            self.end_client_ingestor_endpoint(&key, reason).await;
        }
    }

    async fn end_client_ingestor_endpoint(
        &self,
        key: &DomainNodeRef,
        reason: ClientProducerEndReason,
    ) {
        let Some((_, endpoint)) = self.inner.client_ingestors.remove(key) else {
            return;
        };
        let (done, ended) = oneshot::channel();
        if endpoint
            .commands
            .send(EndpointCommand::End { reason, done })
            .is_err()
        {
            return;
        }
        ended.await.means_shutdown("client ingestor endpoint");
    }

    /// Why an endpoint whose ingestor this node does not run should end, or `None` while the
    /// ingestor is still scheduled here and may start again.
    fn client_endpoint_end_reason(
        &self,
        key: &DomainNodeRef,
        local_node_id: &ClusterNodeName,
    ) -> Option<ClientProducerEndReason> {
        let status = self
            .inner
            .domains
            .get(&key.domain)
            .map(|state| state.status.clone());
        match status {
            None => return Some(ClientProducerEndReason::EndpointRemoved),
            Some(nervix_models::DomainStatus::Stopped) => {
                return Some(ClientProducerEndReason::DomainStopped);
            }
            Some(_) => {}
        }
        let Some(execution) = self.inner.executions.get(&key.domain) else {
            return Some(ClientProducerEndReason::DomainStopped);
        };
        let ingestor = IngestorName::from(key.identifier());
        let Some(plan) = execution
            .revision
            .entrypoints
            .ingestor(&ingestor, Unit::SINGLE)
        else {
            return Some(ClientProducerEndReason::EndpointRemoved);
        };
        if let IngestorInputPlan::Transport(_) = plan.input {
            return Some(ClientProducerEndReason::EndpointChanged);
        }
        let identity = NodeRef::new(ModelKind::Ingestor, ModelName::from(&ingestor));
        let scheduled = execution.revision.nodes.get(&identity)?;
        if Self::scheduled_node_executes_locally(scheduled, Some(local_node_id)) {
            return None;
        }
        Some(ClientProducerEndReason::Relocated)
    }
}

impl IngestorInstance<RuntimeIngestorHostSpec> for ClientProducerConnector {
    fn start(
        self: Box<Self>,
        mut host: RuntimeIngestorHostSpec,
        shutdown: watch::Receiver<bool>,
    ) -> StartedIngestor {
        let allowance = host.start_allowance();
        let RuntimeIngestorHostSpec {
            handles,
            runtime,
            domain,
            ingestor,
            timestamp_source,
            output_routes,
            filter_where,
            metrics,
            parametrized_senders,
            quiesce,
            readiness,
            connector_host,
            unit,
            cut,
            ..
        } = host;
        let Self(ClientProducerConnectorPlan { plan, generation }) = *self;
        let window = plan.window_size();
        let (jobs, receiver) = mpsc::channel(CLIENT_INTAKE_JOB_CAPACITY);
        let execution = Arc::new(ClientExecution {
            contract: plan.contract,
            generation,
            fields: plan.fields,
            window,
            policy: plan.policy,
            jobs,
        });
        let commands = runtime.client_ingestor_endpoint(&domain, &ingestor);
        if commands.send(EndpointCommand::Install(execution)).is_err() {
            debug!(
                domain = domain.as_str(),
                ingestor = ingestor.as_str(),
                "a client ingestor's endpoint ended while its execution was installed"
            );
        }
        let work = runtime.unit_quiesce_counters(
            &domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Ingestor, &ingestor), unit),
        );
        let intake = ClientIntake {
            runtime,
            request: RequestIntake {
                context: IngestGroupContext {
                    handles,
                    domain,
                    ingestor,
                    timestamp_source,
                    output_routes,
                    filter_where,
                },
                parametrized_senders,
                metrics,
                quiesce: quiesce.clone(),
                work,
            },
            schema: plan.schema,
            ack_timeout: plan.policy.ack_timeout,
            allowance,
            cut,
        };
        let submissions = ClientSubmissions {
            jobs: receiver,
            reports: commands.clone(),
            shutdown: shutdown.clone(),
        };
        readiness.mark_ready();
        let run = Box::pin(async move {
            let _connector_host = connector_host;
            let mut requests = std::pin::pin!(intake.run(submissions));
            let publication = watch_client_intake(quiesce, commands, shutdown);
            nervix_primitives::select! {
                () = &mut requests => {}
                () = publication => requests.await,
            }
            readiness.mark_unready();
        });
        StartedIngestor {
            run,
            endpoint_intake: None,
        }
    }
}

impl Endpoint {
    async fn run(mut self) {
        /// What the task takes next.
        enum Next {
            Resolved(ResolvedAcknowledgement),
            Command(Option<EndpointCommand>),
        }

        loop {
            nervix_primitives::task::consume_budget().await;
            // A resolution frees a slot of the window, so it is taken before further commands.
            let next = nervix_primitives::select! {
                biased;
                Some(resolved) = self.acknowledgements.next() => Next::Resolved(resolved),
                command = self.commands.recv() => Next::Command(command),
            };
            let command = match next {
                Next::Resolved(resolved) => {
                    self.resolved(resolved);
                    self.pump();
                    self.publish_gauges();
                    continue;
                }
                Next::Command(Some(command)) => command,
                Next::Command(None) => {
                    // Every command sender is gone: the node is shutting down and ended no
                    // producer itself.
                    self.end(ClientProducerEndReason::ShuttingDown);
                    return;
                }
            };
            match command {
                EndpointCommand::Attach(attach) => self.attach(attach),
                EndpointCommand::Submit {
                    attachment,
                    submission,
                    body,
                } => self.submit(attachment, submission, body),
                EndpointCommand::Clear {
                    attachment,
                    submission,
                } => self.clear(attachment, submission),
                EndpointCommand::Close { attachment } => self.close(attachment),
                EndpointCommand::Detach { attachment } => self.detach(attachment),
                EndpointCommand::Install(execution) => self.install(execution),
                EndpointCommand::Uninstall => self.uninstall(),
                EndpointCommand::Intake(intake) => self.set_intake(intake),
                EndpointCommand::Admission(report) => self.admission(report),
                EndpointCommand::End { reason, done } => {
                    self.end(reason);
                    if done.send(()).is_err() {
                        debug!("the caller that ended a client ingestor endpoint stopped waiting");
                    }
                    return;
                }
            }
            self.pump();
            self.publish_gauges();
        }
    }

    fn attach(&mut self, attach: AttachCommand) {
        let AttachCommand {
            user,
            max_batch_rows,
            expected_fields,
            limits,
            max_batch_bytes,
            serving,
            reply,
        } = attach;
        let attached = self.attached_producer(
            user,
            expected_fields,
            limits,
            max_batch_bytes,
            max_batch_rows,
            serving,
        );
        if reply.send(attached).is_err() {
            // The open was cancelled before its answer arrived; the new attachment has no
            // producer and is released.
            debug!(
                domain = self.domain.as_str(),
                ingestor = self.ingestor.as_str(),
                "a producer open was cancelled before it was answered"
            );
        }
    }

    fn attached_producer(
        &mut self,
        user: UserName,
        expected_fields: Vec<SchemaField>,
        limits: ClientProducerLimits,
        max_batch_bytes: NonZeroU64,
        max_batch_rows: NonZeroU32,
        serving: ProducerServing,
    ) -> Result<AttachedProducer, ClientProducerRefusal> {
        let Some(execution) = self.execution.clone() else {
            return Err(ClientProducerRefusal::EndpointUnavailable);
        };
        if expected_fields != execution.fields {
            return Err(ClientProducerRefusal::SchemaMismatch);
        }
        let max_batch_bytes = max_batch_bytes.min(limits.bytes);
        let grant = ClientProducerGrant {
            batches: limits.batches,
            bytes: limits.bytes,
            max_batch_bytes,
            max_batch_rows,
        };
        let admission_state = self.intake.admission();
        let (events, outcomes) = mpsc::unbounded_channel();
        let (admission, admission_receiver) = watch::channel(admission_state);
        // A fresh identity, ordered by the time the attachment was made.
        let id = ClientAttachmentId::from_u128(uuid_v7().as_u128());
        let description = ClientProducerDescription {
            attachment: id,
            fields: execution.fields.clone(),
            generation: execution.generation,
            contract: execution.contract,
            policy: execution.policy,
            grant,
            admission: admission_state,
        };
        self.attachments.insert(
            id,
            Attachment {
                user,
                generation: execution.generation,
                contract: execution.contract,
                grant,
                queue: VecDeque::new(),
                clearing: VecDeque::new(),
                ready: VecDeque::new(),
                outstanding: HashMap::new(),
                held_bytes: 0,
                events,
                admission,
                closing: false,
                serving,
            },
        );
        debug!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            attachment = %id,
            "a producer attached to a client ingestor"
        );
        Ok(AttachedProducer {
            description,
            events: ClientProducerEvents {
                outcomes,
                admission: admission_receiver,
            },
        })
    }

    fn submit(
        &mut self,
        attachment: ClientAttachmentId,
        submission: ClientSubmissionId,
        body: Bytes,
    ) {
        let Some(entry) = self.attachments.get_mut(&attachment) else {
            // A detached or ended producer's late batch has nobody to answer.
            return;
        };
        let bytes: u64 = body.len().arch_into();
        if entry.closing {
            entry.answer(
                &self.series,
                submission,
                ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::ProducerEnded),
                None,
            );
            return;
        }
        let batches_fit = entry.held_batches() < entry.grant.batches.get().arch_into();
        let bytes_fit = match entry.held_bytes.checked_add(bytes) {
            Some(held) => held <= entry.grant.bytes.get(),
            None => false,
        };
        if !batches_fit || !bytes_fit {
            entry.answer(
                &self.series,
                submission,
                ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::CreditExceeded),
                Some("the batch exceeds the producer's granted credit".to_string()),
            );
            self.end_attachment(attachment, ClientProducerEndReason::ProtocolViolated);
            return;
        }
        if let Some(refusal) = self.intake.refusal() {
            entry.answer(
                &self.series,
                submission,
                ClientSubmissionOutcome::NotAdmitted(refusal),
                None,
            );
            return;
        }
        entry.held_bytes = entry
            .held_bytes
            .checked_add(bytes)
            .verified("the credit check above established that the sum fits");
        entry.queue.push_back(QueuedSubmission { submission, body });
    }

    /// Moves a batch its serving node cleared to the batches ready for the worker. Clearances
    /// arrive in the order the endpoint asked for them, so a clearance names the oldest batch still
    /// being cleared, or a batch the endpoint already refused, which it ignores.
    fn clear(&mut self, attachment: ClientAttachmentId, submission: ClientSubmissionId) {
        let Some(entry) = self.attachments.get_mut(&attachment) else {
            // The producer ended or detached, and every batch it held with it.
            return;
        };
        let Some(oldest) = entry.clearing.front() else {
            return;
        };
        if oldest.submission != submission {
            return;
        }
        let cleared = entry
            .clearing
            .pop_front()
            .verified("the oldest batch being cleared was found above");
        entry.ready.push_back(cleared);
    }

    fn close(&mut self, attachment: ClientAttachmentId) {
        let Some(entry) = self.attachments.get_mut(&attachment) else {
            // The attachment already ended, which closed its outcomes.
            return;
        };
        let released = entry.slotted_batches();
        entry.refuse_unadmitted(&self.series, ClientSubmissionRefusal::ProducerEnded);
        entry.closing = true;
        self.release_window_slots(released);
        self.release_if_closed(attachment);
    }

    /// Returns the slots of the window that batches held without reaching the worker.
    fn release_window_slots(&mut self, slots: usize) {
        self.window_used = self.window_used.checked_sub(slots).verified(
            "every batch being cleared or ready for the worker holds one slot of the window",
        );
    }

    /// Releases a closing attachment once every batch it admitted has its outcome. Dropping it
    /// closes its outcomes behind the last one.
    fn release_if_closed(&mut self, attachment: ClientAttachmentId) {
        let finished = match self.attachments.get(&attachment) {
            Some(entry) => entry.closing && entry.outstanding.is_empty(),
            None => false,
        };
        if !finished {
            return;
        }
        self.attachments
            .shift_remove(&attachment)
            .verified("the attachment was found above, and this task alone removes attachments");
        debug!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            attachment = %attachment,
            "a closed producer was released"
        );
    }

    /// Lets go of a producer without answering it. Its admitted batches continue in the graph,
    /// and the batches it held that never reached the worker are dropped with their slots.
    fn detach(&mut self, attachment: ClientAttachmentId) {
        let Some(entry) = self.attachments.shift_remove(&attachment) else {
            return;
        };
        self.release_window_slots(entry.slotted_batches());
        debug!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            attachment = %attachment,
            "a producer detached from a client ingestor"
        );
    }

    fn install(&mut self, execution: Arc<ClientExecution>) {
        let mut ended = Vec::new();
        for (id, entry) in &self.attachments {
            if entry.generation != execution.generation {
                ended.push(EndedAttachment {
                    attachment: *id,
                    reason: ClientProducerEndReason::DomainStopped,
                });
            } else if entry.contract != execution.contract {
                ended.push(EndedAttachment {
                    attachment: *id,
                    reason: ClientProducerEndReason::EndpointChanged,
                });
            }
        }
        for EndedAttachment { attachment, reason } in ended {
            self.end_attachment(attachment, reason);
        }
        self.abandon_interrupted_job();
        self.execution = Some(execution);
        // The new execution's intake watch starts after this installation was sent, so its first
        // report, which opens admission, is applied after this.
        self.set_intake(ClientIntakeState::Suspended);
    }

    fn uninstall(&mut self) {
        self.abandon_interrupted_job();
        self.execution = None;
        self.set_intake(ClientIntakeState::Suspended);
    }

    /// Answers the batch handed to a worker that never reported it.
    ///
    /// A stopping worker reports every batch it took and refuses the one it was handed and never
    /// took, and its task is joined before the execution is uninstalled. A batch still held here
    /// was therefore taken by a worker whose task ended without finishing its stop, as a panic ends
    /// it, possibly while dispatching it, so whether any of it entered the graph is unknown.
    fn abandon_interrupted_job(&mut self) {
        let Some(HandedOffBatch {
            attachment,
            submission,
        }) = self.in_intake.take()
        else {
            return;
        };
        self.answer_interrupted(attachment, submission);
    }

    /// Answers a batch whose dispatch ended before it finished: whether any of it entered the graph
    /// is unknown.
    fn answer_interrupted(
        &mut self,
        attachment: ClientAttachmentId,
        submission: ClientSubmissionId,
    ) {
        self.window_used = self
            .window_used
            .checked_sub(1)
            .verified("the batch handed to the worker holds one slot of the window");
        self.answer_outstanding(
            attachment,
            submission,
            ClientSubmissionOutcome::OutcomeUnknown(ClientOutcomeUncertainty::Interrupted),
            None,
        );
    }

    fn set_intake(&mut self, intake: ClientIntakeState) {
        self.intake = intake;
        let admission = intake.admission();
        let refusal = intake.refusal();
        let mut released: usize = 0;
        for entry in self.attachments.values_mut() {
            if let Some(refusal) = refusal {
                released = released
                    .checked_add(entry.slotted_batches())
                    .assured("the released slots are bounded by the window");
                entry.refuse_unadmitted(&self.series, refusal);
            }
            entry.admission.send_if_modified(|current| {
                let changed = *current != admission;
                *current = admission;
                changed
            });
        }
        self.release_window_slots(released);
    }

    fn admission(&mut self, report: AdmissionReport) {
        let AdmissionReport {
            attachment,
            submission,
            result,
        } = report;
        if self.in_intake
            == Some(HandedOffBatch {
                attachment,
                submission,
            })
        {
            self.in_intake = None;
        }
        match result {
            AdmissionResult::Admitted {
                completion,
                ack_timeout,
            } => {
                // An execution that stopped since keeps no hold on the batch: its ACK root still
                // decides the outcome.
                self.watch_acknowledgement(attachment, submission, completion, ack_timeout);
            }
            AdmissionResult::Refused { refusal, detail } => {
                self.window_used = self
                    .window_used
                    .checked_sub(1)
                    .verified("a batch the worker refused held one slot of the window");
                self.answer_outstanding(
                    attachment,
                    submission,
                    ClientSubmissionOutcome::NotAdmitted(refusal),
                    detail,
                );
            }
            AdmissionResult::Interrupted => self.answer_interrupted(attachment, submission),
        }
    }

    fn resolved(&mut self, resolved: ResolvedAcknowledgement) {
        let ResolvedAcknowledgement {
            attachment,
            submission,
            acknowledgement,
        } = resolved;
        #[cfg(feature = "testing")]
        if let ClientSubmissionOutcome::ProcessingFailed(failure) = &acknowledgement.outcome {
            debug!(
                domain = self.domain.as_str(),
                ingestor = self.ingestor.as_str(),
                attachment = %attachment,
                ?submission,
                ?failure,
                detail = acknowledgement.detail.as_deref(),
                "an admitted client batch failed its downstream acknowledgement"
            );
        }
        self.window_used = self
            .window_used
            .checked_sub(1)
            .verified("an admitted batch holds one slot of the window until it is resolved");
        self.answer_outstanding(
            attachment,
            submission,
            acknowledgement.outcome,
            acknowledgement.detail,
        );
    }

    /// Answers a batch an attachment holds outstanding, if the attachment still holds it.
    fn answer_outstanding(
        &mut self,
        attachment: ClientAttachmentId,
        submission: ClientSubmissionId,
        outcome: ClientSubmissionOutcome,
        detail: Option<String>,
    ) {
        let Some(entry) = self.attachments.get_mut(&attachment) else {
            return;
        };
        let Some(bytes) = entry.outstanding.remove(&submission) else {
            return;
        };
        entry.held_bytes = entry
            .held_bytes
            .checked_sub(bytes)
            .verified("an outstanding batch's bytes were added when it was queued");
        entry.answer(&self.series, submission, outcome, detail);
        self.release_if_closed(attachment);
    }

    /// Awaits an admitted batch's acknowledgement among this task's commands.
    fn watch_acknowledgement(
        &mut self,
        attachment: ClientAttachmentId,
        submission: ClientSubmissionId,
        completion: AckCompletion,
        ack_timeout: Duration,
    ) {
        let resolution = async move {
            let acknowledgement = await_client_acknowledgement(completion, ack_timeout).await;
            ResolvedAcknowledgement {
                attachment,
                submission,
                acknowledgement,
            }
        };
        self.acknowledgements.push(Box::pin(resolution));
    }

    /// Hands out every batch the execution can take now, while it admits. While the window has
    /// room, the attachments take their turns, and each turn gives the attachment's next queued
    /// batch a slot of the window whether or not the worker is free, so a busy worker never passes
    /// a producer over: a local producer's batch is then ready for the worker, and a forwarded
    /// producer's batch waits for its serving node to clear it first. A free worker takes a ready
    /// batch.
    fn pump(&mut self) {
        let Some(execution) = self.execution.clone() else {
            return;
        };
        if self.intake != ClientIntakeState::Open {
            return;
        }
        // Each batch handed out takes the worker or a slot of the window, so this ends after at
        // most one batch per slot and one more for the worker.
        while self.hand_out_one(&execution) {}
    }

    /// Hands out one batch, or returns `false` when nothing can be handed out now.
    fn hand_out_one(&mut self, execution: &ClientExecution) -> bool {
        if self.in_intake.is_none() && self.hand_ready_batch(execution) {
            return true;
        }
        if self.window_used >= execution.window.get() {
            return false;
        }
        self.take_next_turn()
    }

    /// The attachment `step` places after the one whose turn is next, among `count` of them.
    fn turn_index(&self, step: usize, count: usize) -> usize {
        let position = self
            .cursor
            .checked_add(step)
            .assured("the cursor and the step are both bounded by the attachment count");
        position % count
    }

    /// Hands the free worker the oldest ready batch of the first attachment in turn that holds
    /// one.
    fn hand_ready_batch(&mut self, execution: &ClientExecution) -> bool {
        let count = self.attachments.len();
        for step in 0..count {
            let index = self.turn_index(step, count);
            let Some((id, entry)) = self.attachments.get_index_mut(index) else {
                continue;
            };
            let Some(ready) = entry.ready.pop_front() else {
                continue;
            };
            let job = entry.outstanding_job(*id, ready);
            self.dispatch(execution, job);
            return true;
        }
        false
    }

    /// Gives the next attachment in turn that queued a batch a slot of the window for it. A local
    /// producer's batch is then ready for the worker; a forwarded producer's batch is sent to be
    /// cleared first.
    fn take_next_turn(&mut self) -> bool {
        let count = self.attachments.len();
        for step in 0..count {
            let index = self.turn_index(step, count);
            let Some((_, entry)) = self.attachments.get_index_mut(index) else {
                continue;
            };
            let Some(queued) = entry.queue.pop_front() else {
                continue;
            };
            match &entry.serving {
                ProducerServing::Local => entry.ready.push_back(queued),
                ProducerServing::Forwarded {
                    clearance_requests, ..
                } => {
                    // A serving node that is gone detaches the producer, which returns the slot.
                    clearance_requests
                        .send(queued.submission)
                        .means_peer_left("forwarded client producer");
                    entry.clearing.push_back(queued);
                }
            }
            self.take_window_slot(index);
            return true;
        }
        false
    }

    /// Takes one slot of the window for the batch of the attachment at `index`, whose turn it was,
    /// and passes the turn to the attachment after it.
    fn take_window_slot(&mut self, index: usize) {
        self.window_used = self
            .window_used
            .checked_add(1)
            .assured("the window is below its configured size, checked before a turn is taken");
        self.cursor = index
            .checked_add(1)
            .assured("an index below the attachment count has a successor");
    }

    /// Hands the free worker one outstanding batch that holds a slot of the window. A worker that
    /// stopped before its execution was uninstalled takes nothing: the batch is refused like any
    /// batch arriving while admission is held, and its slot is returned.
    fn dispatch(&mut self, execution: &ClientExecution, job: AdmissionJob) {
        let handed = HandedOffBatch {
            attachment: job.attachment,
            submission: job.submission,
        };
        let refused = match execution.jobs.try_send(job) {
            Ok(()) => {
                self.in_intake = Some(handed);
                return;
            }
            Err(mpsc::error::TrySendError::Full(job) | mpsc::error::TrySendError::Closed(job)) => {
                job
            }
        };
        self.window_used = self
            .window_used
            .checked_sub(1)
            .verified("the batch the worker did not take held one slot of the window");
        self.answer_outstanding(
            refused.attachment,
            refused.submission,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::Suspended),
            None,
        );
    }

    fn end_attachment(&mut self, attachment: ClientAttachmentId, reason: ClientProducerEndReason) {
        let Some(entry) = self.attachments.shift_remove(&attachment) else {
            return;
        };
        debug!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            attachment = %attachment,
            reason = reason.as_ref(),
            "a client ingestor ended a producer"
        );
        if let Some(held) = self.in_intake
            && held.attachment == attachment
        {
            // The worker still reports the batch; its report finds the attachment gone.
            debug!("an ended producer had a batch with the admission worker");
        }
        self.release_window_slots(entry.slotted_batches());
        entry.end(&self.series, reason);
    }

    fn end(&mut self, reason: ClientProducerEndReason) {
        // Every admitted batch is answered below as of unknown outcome, so its acknowledgement
        // is no longer awaited.
        self.acknowledgements.clear();
        let attachments = std::mem::take(&mut self.attachments);
        if !attachments.is_empty() {
            info!(
                domain = self.domain.as_str(),
                ingestor = self.ingestor.as_str(),
                producers = attachments.len(),
                reason = reason.as_ref(),
                "ended the producers of a client ingestor"
            );
        }
        for (_, entry) in attachments {
            entry.end(&self.series, reason);
        }
        self.window_used = 0;
        self.in_intake = None;
        self.publish_gauges();
    }

    /// Publishes the endpoint's counts for `DESCRIBE` and metrics when a command changed them.
    fn publish_gauges(&mut self) {
        let mut gauges = ClientIngestorGauges {
            admitted_batches: self.window_used.arch_into(),
            ..ClientIngestorGauges::default()
        };
        for entry in self.attachments.values() {
            let batches: u64 = entry.held_batches().arch_into();
            gauges.producers = gauges
                .producers
                .checked_add(1)
                .assured("every counted attachment is held in memory");
            if entry.is_forwarded() {
                gauges.forwarded_producers = gauges
                    .forwarded_producers
                    .checked_add(1)
                    .assured("every counted attachment is held in memory");
            }
            gauges.outstanding_batches = gauges
                .outstanding_batches
                .checked_add(batches)
                .assured("every counted batch is held in memory");
            gauges.outstanding_bytes = gauges
                .outstanding_bytes
                .checked_add(entry.held_bytes)
                .assured("every counted byte is held in memory");
        }
        if gauges == self.published {
            return;
        }
        self.published = gauges;
        self.gauges.publish(gauges);
        self.series.set(gauges);
    }
}

/// The producers attached to one client ingestor's endpoint, as its metrics and `DESCRIBE`
/// report them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ClientIngestorGauges {
    pub(crate) producers: u64,
    /// Producers whose sessions another node serves and forwards their batches from.
    pub(crate) forwarded_producers: u64,
    /// Batches the producers submitted that have no outcome yet.
    pub(crate) outstanding_batches: u64,
    /// The Arrow IPC bytes of those batches.
    pub(crate) outstanding_bytes: u64,
    /// Batches holding a slot of the acknowledgement window: being admitted, or admitted and
    /// awaiting their acknowledgement. Every producer shares the window, so this never exceeds
    /// its size however many producers are attached.
    pub(crate) admitted_batches: u64,
}

/// How one admitted batch's acknowledgement resolved, and what its producer is told about it.
struct ClientAcknowledgement {
    outcome: ClientSubmissionOutcome,
    detail: Option<String>,
}

/// The resolved acknowledgement of one admitted batch, and the batch it answers.
struct ResolvedAcknowledgement {
    attachment: ClientAttachmentId,
    submission: ClientSubmissionId,
    acknowledgement: ClientAcknowledgement,
}

/// Waits for an admitted batch's ACK root. The timeout counts the time without progress, so a
/// batch whose downstream work keeps reporting that it is alive does not time out.
async fn await_client_acknowledgement(
    mut completion: AckCompletion,
    ack_timeout: Duration,
) -> ClientAcknowledgement {
    loop {
        nervix_primitives::task::consume_budget().await;
        let progress = nervix_primitives::declare_timer!(
            silence,
            "Silence bound on a client batch's root",
            nervix_primitives::time::timeout(ack_timeout, completion.wait_for_progress())
        )
        .await;
        match progress {
            Ok(AckProgress::Alive) => {}
            Ok(AckProgress::Complete(AckOutcome::Ack)) => {
                return ClientAcknowledgement {
                    outcome: ClientSubmissionOutcome::Completed,
                    detail: None,
                };
            }
            Ok(AckProgress::Complete(AckOutcome::NoAck(reason))) => {
                return ClientAcknowledgement {
                    outcome: ClientSubmissionOutcome::ProcessingFailed(
                        ClientProcessingFailure::Rejected,
                    ),
                    detail: Some(bounded_detail(reason)),
                };
            }
            Err(_) => {
                return ClientAcknowledgement {
                    outcome: ClientSubmissionOutcome::ProcessingFailed(
                        ClientProcessingFailure::AckTimedOut,
                    ),
                    detail: Some(format!(
                        "no acknowledgement progress within {}",
                        humantime::format_duration(ack_timeout)
                    )),
                };
            }
        }
    }
}

/// A failure's description cut to what one outcome carries, at a character boundary.
fn bounded_detail(mut detail: String) -> String {
    if detail.len() <= MAX_OUTCOME_DETAIL_BYTES {
        return detail;
    }
    let mut end = MAX_OUTCOME_DETAIL_BYTES;
    while !detail.is_char_boundary(end) {
        end = end
            .checked_sub(1)
            .assured("index zero is a character boundary, so the search stops there");
    }
    detail.truncate(end);
    detail
}

/// Tells an endpoint whenever its execution's quiesce publication changes whether batches are
/// admitted, starting with the state at installation.
async fn watch_client_intake(
    quiesce: Arc<IngestorQuiesceControl>,
    reports: mpsc::UnboundedSender<EndpointCommand>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut observation = quiesce.observation();
    loop {
        nervix_primitives::task::consume_budget().await;
        let state = quiesce.client_intake_state();
        if reports.send(EndpointCommand::Intake(state)).is_err() {
            // The endpoint ended, and nothing it served is left to tell.
            return;
        }
        nervix_primitives::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
            () = quiesce.wait_for_change_since(&mut observation) => {}
        }
    }
}

/// What the allowance decided on one batch.
enum BatchAllowance {
    /// The allowance admitted the batch, which the worker validates and dispatches.
    Admitted,
    /// No allowance can ever admit the batch, which is consumed as this rejection.
    Rejected(RateLimitRejection),
    /// The worker answers the batch with this refusal without charging it.
    Refused(ClientSubmissionRefusal),
    /// The execution stopped while the batch waited for the allowance.
    Stopped,
}

impl ClientIntake {
    /// Admits batches until the execution stops, reporting every batch it takes, admitted or
    /// refused.
    async fn run(mut self, mut submissions: ClientSubmissions) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(job) = submissions.next_job().await else {
                return;
            };
            let attachment = job.attachment;
            let submission = job.submission;
            let allowance = self
                .wait_for_allowance(&job, &mut submissions.shutdown)
                .await;
            let result = match allowance {
                BatchAllowance::Admitted => self.admit(job, &mut submissions.shutdown).await,
                BatchAllowance::Rejected(rejection) => self.consume_rejected(&rejection).await,
                BatchAllowance::Refused(refusal) => AdmissionResult::Refused {
                    refusal,
                    detail: None,
                },
                // Nothing of the batch was dispatched, so its producer sends it again once the
                // ingestor runs again, as it does a batch the stopping worker never took.
                BatchAllowance::Stopped => AdmissionResult::Refused {
                    refusal: ClientSubmissionRefusal::Suspended,
                    detail: None,
                },
            };
            let reported = submissions.report(AdmissionReport {
                attachment,
                submission,
                result,
            });
            if !reported {
                return;
            }
            // A stop that a wait of this batch already saw on the receiver changes it no more.
            if *submissions.shutdown.borrow() {
                submissions.refuse_untaken_jobs();
                return;
            }
        }
    }

    /// Holds the batch `job` carries until the execution's allowance admits it, costing it once
    /// before it is decoded, in its encoded bytes, its rows and its producer's identity.
    ///
    /// A batch whose framing its decoder refuses is not charged: decoding refuses it with nothing
    /// dispatched. The wait is on the boundary's timer, and the allowance is asked again when it
    /// ends. A stop ends the costing and the wait; a quiesce does not, and the fence the worker
    /// checks once the batch is admitted refuses it if a quiesce engaged meanwhile.
    async fn wait_for_allowance(
        &mut self,
        job: &AdmissionJob,
        shutdown: &mut watch::Receiver<bool>,
    ) -> BatchAllowance {
        let Some(allowance) = self.allowance.as_mut() else {
            return BatchAllowance::Admitted;
        };
        let max_rows = NonZeroUsize::new(job.max_batch_rows.get().arch_into())
            .assured("an attachment grants a positive row limit");
        let Ok(scanned) = IpcMessages::new(&job.body).scan(Some(max_rows)) else {
            return BatchAllowance::Admitted;
        };
        let Ok(rows) = usize::try_from(scanned.rows) else {
            return BatchAllowance::Admitted;
        };
        let fields = ClientBatchMetadata {
            user: &job.user,
            payload_bytes: job.body.len(),
        };
        let metadata = IngestMetadataRow::headers(&nervix_connector::NoIngestHeaders, &fields);
        let run = ProgramRun {
            executor: self.runtime.executor(),
            now: actual_utc_now(),
            ack_timing: self.request.context.handles.remote_ack_timing(),
        };
        let payloads = [metadata];
        let costing = allowance.costs(run, &payloads, Some(rows));
        let Some(costs) = until_stopped(shutdown, std::pin::pin!(costing)).await else {
            return BatchAllowance::Refused(self.stopped_refusal());
        };
        let cost = match costs {
            Ok(mut costs) => costs
                .pop()
                .verified("the allowance costs every payload it is given"),
            Err(error) => {
                debug!(
                    domain = self.request.context.domain.as_str(),
                    ingestor = self.request.context.ingestor.as_str(),
                    error = %format_args!("{error:#}"),
                    "a client batch could not be costed for its RATE LIMIT allowance"
                );
                return BatchAllowance::Refused(ClientSubmissionRefusal::Busy);
            }
        };
        let charges = match cost {
            PayloadCost::Charges(charges) => charges,
            PayloadCost::Rejected { clause, cause } => {
                return BatchAllowance::Rejected(RateLimitRejection::new(
                    clause,
                    cause,
                    &metadata,
                    actual_utc_now(),
                ));
            }
        };
        let mut held_since: Option<Instant> = None;
        let decided = loop {
            nervix_primitives::task::consume_budget().await;
            let decision = match allowance.admit(&charges) {
                Ok(decision) => decision,
                Err(error) => {
                    debug!(
                        domain = self.request.context.domain.as_str(),
                        ingestor = self.request.context.ingestor.as_str(),
                        error = %format_args!("{error:#}"),
                        "a client batch could not be admitted through its RATE LIMIT allowance"
                    );
                    break BatchAllowance::Refused(ClientSubmissionRefusal::Busy);
                }
            };
            let until = match decision {
                AllowanceDecision::Admitted => break BatchAllowance::Admitted,
                AllowanceDecision::AboveBurst {
                    clause,
                    cost,
                    burst,
                } => {
                    break BatchAllowance::Rejected(RateLimitRejection::new(
                        clause,
                        RateLimitRejectionCause::AboveBurst { cost, burst },
                        &metadata,
                        actual_utc_now(),
                    ));
                }
                AllowanceDecision::WaitUntil { until, .. } => until,
            };
            if held_since.is_none() {
                held_since = Some(Instant::now());
                allowance.record_hold_started();
            }
            // A stop an earlier wait already saw on this receiver changes it no more.
            if *shutdown.borrow() {
                break BatchAllowance::Stopped;
            }
            // The deadline is the boundary's timer; once it passes, the allowance is asked again.
            let changed = nervix_primitives::declare_timer!(
                pacing,
                "Hold a client batch until its allowance returns",
                timeout_at(until, shutdown.changed())
            )
            .await;
            if let Ok(changed) = changed
                && (changed.is_err() || *shutdown.borrow())
            {
                break BatchAllowance::Stopped;
            }
        };
        if let Some(started) = held_since {
            allowance.record_hold_ended(started.elapsed());
        }
        decided
    }

    /// Consumes a batch no allowance can ever admit: offers its error to the ingestor's own arms,
    /// counts it, and answers it `processing_failed` with cause `rejected` through an ACK root
    /// that fails at once. Under a quiesce the batch is refused instead and charged nothing, since
    /// its producer sends it again once admission reopens.
    async fn consume_rejected(&self, rejection: &RateLimitRejection) -> AdmissionResult {
        // The batch counts among the ingestor's work until its own arms handled the rejection.
        let AdmittedClientBatch {
            root,
            completion,
            work: _handled,
        } = match self.request.track_client_batch() {
            Ok(admitted) => admitted,
            Err(refusal) => {
                return AdmissionResult::Refused {
                    refusal,
                    detail: None,
                };
            }
        };
        let allowance = self
            .allowance
            .as_ref()
            .verified("only an execution with a RATE LIMIT allowance rejects a batch through it");
        // The batch's answer is its rejection, so what the ingestor's arms send of it waits for
        // nothing the producer waits for. A client batch has no transport payload or metadata.
        let handling = allowance.reject(
            rejection,
            RefusedPayload {
                bytes: None,
                metadata: None,
                acks: AckSet::empty(),
            },
        );
        if self
            .cut
            .run_until_cancelled(std::pin::pin!(handling))
            .await
            .is_none()
        {
            debug!(
                domain = self.request.context.domain.as_str(),
                ingestor = self.request.context.ingestor.as_str(),
                "an enforced stop ended what the ingestor's arms sent of a rejected client batch"
            );
        }
        root.no_ack(format!("rate limit rejection {rejection}"));
        AdmissionResult::Admitted {
            completion,
            ack_timeout: self.ack_timeout,
        }
    }

    /// What the producer of a batch this execution had not admitted when it stopped is told: what
    /// the admission fence would refuse it with under the ingestor's quiesce, and otherwise that
    /// the ingestor is suspended, so it sends the batch again once the ingestor runs again.
    fn stopped_refusal(&self) -> ClientSubmissionRefusal {
        let quiesced = self.request.quiesce.client_intake_state().refusal();
        quiesced.unwrap_or(ClientSubmissionRefusal::Suspended)
    }
}

/// The admission worker's side of its endpoint: the batch handed over, one at a time, the reports
/// sent back, and the signal that stops the execution.
struct ClientSubmissions {
    jobs: mpsc::Receiver<AdmissionJob>,
    reports: mpsc::UnboundedSender<EndpointCommand>,
    shutdown: watch::Receiver<bool>,
}

impl ClientSubmissions {
    /// The next batch handed over, or `None` once the execution stops. A stopping worker first
    /// refuses the batch it was handed and never took.
    async fn next_job(&mut self) -> Option<AdmissionJob> {
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                changed = self.shutdown.changed() => {
                    if changed.is_err() || *self.shutdown.borrow() {
                        self.refuse_untaken_jobs();
                        return None;
                    }
                }
                job = self.jobs.recv() => return job,
            }
        }
    }

    /// Refuses the batch the endpoint handed over and the stopping worker never took: nothing of
    /// it was dispatched. Closing the channel first makes the endpoint refuse any later batch
    /// itself.
    fn refuse_untaken_jobs(&mut self) {
        self.jobs.close();
        while let Ok(job) = self.jobs.try_recv() {
            let reported = self.report(AdmissionReport {
                attachment: job.attachment,
                submission: job.submission,
                result: AdmissionResult::Refused {
                    refusal: ClientSubmissionRefusal::Suspended,
                    detail: None,
                },
            });
            if !reported {
                return;
            }
        }
    }

    /// Reports one batch to the endpoint. `false` means the endpoint ended, and it answered every
    /// batch it held when it did.
    fn report(&self, report: AdmissionReport) -> bool {
        self.reports
            .send(EndpointCommand::Admission(report))
            .is_ok()
    }
}

impl ClientIntake {
    /// Validates one batch and dispatches it into the graph under a new ACK root.
    ///
    /// The batch is not admitted while it is validated, and no drain waits for it, so any `stop`
    /// ends that and leaves the batch to its producer. Once admitted it is work in motion, which
    /// only an enforced stop cuts.
    async fn admit(&self, job: AdmissionJob, stop: &mut watch::Receiver<bool>) -> AdmissionResult {
        let payload_bytes = job.body.len();
        let limits = ClientBatchLimits {
            max_bytes: job.max_batch_bytes,
            max_rows: NonZeroUsize::new(job.max_batch_rows.get().arch_into())
                .assured("an attachment grants a positive row limit"),
        };
        let decoding = self
            .schema
            .decode_client_batch(self.runtime.executor(), job.body, limits);
        let Some(decoded) = until_stopped(stop, std::pin::pin!(decoding)).await else {
            return AdmissionResult::Refused {
                refusal: self.stopped_refusal(),
                detail: None,
            };
        };
        let batch = match decoded {
            Ok(batch) => batch,
            Err(error) => {
                let failure = error.current_context();
                let Some(defect) = failure.defect() else {
                    return AdmissionResult::Refused {
                        refusal: ClientSubmissionRefusal::Busy,
                        detail: None,
                    };
                };
                return AdmissionResult::Refused {
                    refusal: ClientSubmissionRefusal::InvalidBatch(defect),
                    detail: Some(bounded_detail(failure.to_string())),
                };
            }
        };
        let AdmittedClientBatch {
            root,
            completion,
            work,
        } = match self.request.track_client_batch() {
            Ok(admitted) => admitted,
            Err(refusal) => {
                return AdmissionResult::Refused {
                    refusal,
                    detail: None,
                };
            }
        };
        let batch = ClientBatchDispatch {
            user: &job.user,
            batch,
            payload_bytes,
            acks: root.attached(),
            ingested_at: actual_utc_now(),
        };
        let dispatch = self.request.dispatch_client_batch(&self.runtime, batch);
        let Some(dispatched) = self.cut.run_until_cancelled(std::pin::pin!(dispatch)).await else {
            // The root goes with the batch, as an interrupted request's does: what is left of its
            // outcome is that nobody knows it.
            return AdmissionResult::Interrupted;
        };
        // The batch's rows are in the graph, which counts them from here on.
        drop(work);
        match dispatched {
            Ok(()) => root.ack_success(),
            Err(error) => {
                debug!(
                    domain = self.request.context.domain.as_str(),
                    ingestor = self.request.context.ingestor.as_str(),
                    error = %format_args!("{error:#}"),
                    "a client batch failed after it was admitted"
                );
                root.no_ack(error.current_context().to_string());
            }
        }
        AdmissionResult::Admitted {
            completion,
            ack_timeout: self.ack_timeout,
        }
    }
}

/// A validated client batch its ingestor's quiesce let in.
pub(in crate::runtime) struct AdmittedClientBatch {
    /// The batch's ACK root, whose own share its holder resolves once the batch is dispatched.
    pub(in crate::runtime) root: AckSet,
    pub(in crate::runtime) completion: AckCompletion,
    /// Counts the batch among its ingestor's work until its rows are in the graph. A stop's drain
    /// reads no ACK root, so this is what it waits for.
    pub(in crate::runtime) work: NodeQuiesceWorkGuard,
}

impl RequestIntake {
    /// Admits a validated client batch as [`IngestorQuiesceControl::track_client_batch`] decides,
    /// under this intake's ACK roots and counted among its ingestor's work.
    fn track_client_batch(&self) -> Result<AdmittedClientBatch, ClientSubmissionRefusal> {
        self.quiesce
            .track_client_batch(self.context.handles.ack_root_trackers(), &self.work)
    }
}

impl IngestorQuiesceControl {
    /// Tracks the ACK root of a validated client batch and counts the batch among its ingestor's
    /// `work`, and then decides whether it may be dispatched: the fence against a quiesce that
    /// engaged while the batch was validated.
    ///
    /// The root is tracked and the batch counted before the decision is read, so either the drain
    /// that follows a quiesce counts this batch and waits for it, or this read observes the quiesce
    /// and the batch is refused with its root resolved before anything was dispatched under it.
    /// Each count is raised with a read-modify-write, and a drain reaches it with one after the
    /// quiesce, so whichever comes second observes the first, as `AckRootTracker::outstanding`
    /// explains.
    pub(in crate::runtime) fn track_client_batch(
        &self,
        trackers: &IngestorAckRootTrackers,
        work: &Arc<NodeQuiesceCounters>,
    ) -> Result<AdmittedClientBatch, ClientSubmissionRefusal> {
        let (root, completion) = trackers.tracked_root();
        let work = NodeQuiesceWorkGuard::begin(work.clone());
        if let Some(refusal) = self.client_intake_state().refusal() {
            root.ack_success();
            return Err(refusal);
        }
        Ok(AdmittedClientBatch {
            root,
            completion,
            work,
        })
    }

    /// Whether a client ingestor admits a batch under the current publication. An ownership
    /// handoff or a shutdown stops intake for good on this execution; every other hold is a
    /// suspension that the release ends.
    pub(in crate::runtime) fn client_intake_state(&self) -> ClientIntakeState {
        match self.cause() {
            None => ClientIntakeState::Open,
            Some(IngestorQuiesceCause::OwnershipHandoff | IngestorQuiesceCause::Shutdown) => {
                ClientIntakeState::Draining
            }
            Some(
                IngestorQuiesceCause::EntityHold
                | IngestorQuiesceCause::DomainPause
                | IngestorQuiesceCause::DomainStop
                | IngestorQuiesceCause::MemoryPressure,
            ) => ClientIntakeState::Suspended,
        }
    }
}

#[cfg(test)]
#[path = "client_ingestor_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "client_ingestor_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(all(test, feature = "loom"))]
#[path = "client_ingestor_loom_models.rs"]
mod loom_models;
