//! Routes a client emitter consumer to the node executing its emitter.
//!
//! Layer: edges.
//! - **Owns.** The local attachment or authenticated interconnect stream for one consumer,
//!   forwarding its Arrow attempts in chunks one frame within both nodes' relay bounds carries,
//!   which each node's startup preflight checked carry a chunk, its settlement, and detaching it
//!   when either peer disappears.
//! - **Depends on.** The node's volatile emitter endpoint and the interconnect duplex contract.
//! - **Must not know.** Session request frames, Plexus text, or graph processing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::num::{NonZeroU32, NonZeroU64};

use arch_into::ArchInto as _;
use bytes::Bytes;
use futures_util::StreamExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::EmitterOpenRefusal;
use nervix_execution::{AdmissionError, MemoryClass, Reservation};
use nervix_interconnect::{
    ChargedItem, DuplexItems, DuplexResponses, HandlerRegistrationError, InterconnectDuplexRequest,
    PoolClass, RequestSubquota, StreamHandlerError, Transport,
};
use nervix_models::{
    AnnouncedLinkHeartbeat, ClientConsumerLimits, ClientLinkCapabilities, ClusterNodeName,
    DomainName, EmitterName, RelayName, SchemaField, Timestamp,
};
use nervix_primitives::{
    stream::wrappers::ReceiverStream,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc, oneshot,
    },
    time::Instant,
};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use tracing::debug;
use uuid::Uuid;

use super::client_link_bounds::ClientLinkBounds;
use crate::runtime::{
    ClientEmitterAnswer, ClientEmitterDelivery, ClientEmitterDescription, ClientEmitterRefusal,
    ClientEmitterResponder, Runtime,
};

/// The most bytes one delivery chunk of a consumer stream carries. The executing node splits a
/// delivery at it, or at less when a frame within either node's relay bound carries less, and the
/// serving node refuses a chunk larger than it announced as a break of the stream contract.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "both nodes of a consumer stream split and check delivery chunks at one MiB"
    )
)]
const CHUNK_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
struct OpenConsumerStream {
    serving_node: ClusterNodeName,
    heartbeat: AnnouncedLinkHeartbeat,
    domain: DomainName,
    emitter: EmitterName,
    expected_fields: Vec<SchemaField>,
    limits: ClientConsumerLimits,
    /// The largest delivery chunk the serving node takes in one frame: [`CHUNK_BYTES`], or what a
    /// `DeliveryChunk` frame within its committed relay batch bound carries if that is less.
    largest_chunk: NonZeroU32,
}

impl InterconnectDuplexRequest for OpenConsumerStream {
    type Item = ConsumerItem;
    type Response = ConsumerEvent;
    const NAME: &'static str = "client_consumer_stream";
    const CLASS: PoolClass = PoolClass::Relay;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    const SETUP_DEADLINE: nervix_interconnect::DuplexSetupDeadline =
        nervix_interconnect::DuplexSetupDeadline::ConnectionSetup;
}

#[derive(Debug, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
enum ConsumerItem {
    Settle {
        key: u64,
        reference: [u8; 16],
        answer: ClientEmitterAnswer,
    },
    Heartbeat,
    Close,
}

#[derive(Debug, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
enum ConsumerEvent {
    Opened {
        description: ClientEmitterDescription,
        heartbeat: AnnouncedLinkHeartbeat,
    },
    Refused(ClientEmitterRefusal),
    DeliveryStart {
        identity: [u8; 16],
        reference: [u8; 16],
        source: RelayName,
        branch_fingerprint: Option<[u8; 32]>,
        members: u32,
        execution_now: Timestamp,
        bytes: u32,
    },
    DeliveryChunk {
        bytes: Vec<u8>,
        last: bool,
    },
    Settled {
        key: u64,
        outcome: Result<(), ClientEmitterRefusal>,
    },
    Ended,
    Heartbeat,
}

impl ConsumerEvent {
    /// What a `DeliveryChunk` frame encodes besides its chunk. rkyv writes the chunk's bytes first
    /// and then the archived frame as its root at the root's alignment, so the archive root and
    /// that alignment bound everything else.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a delivery chunk frame stores its bytes and then its archive root at the \
                      root's alignment"
        )
    )]
    const CHUNK_ENVELOPE_BYTES: usize =
        size_of::<ArchivedConsumerEvent>() + align_of::<ArchivedConsumerEvent>() - 1;

    /// The largest chunk one `DeliveryChunk` frame carries within a frame bound of `frame_bytes`,
    /// never more than [`CHUNK_BYTES`], or `None` when the bound cannot hold the frame's envelope
    /// and a byte beside it.
    fn largest_chunk_within(frame_bytes: u64) -> Option<NonZeroU32> {
        let envelope: u64 = Self::CHUNK_ENVELOPE_BYTES.arch_into();
        let room = frame_bytes.checked_sub(envelope)?;
        let most: u64 = CHUNK_BYTES.arch_into();
        let chunk = u32::try_from(room.min(most)).assured("a chunk of at most one MiB fits u32");
        NonZeroU32::new(chunk)
    }

    /// The smallest frame bound that carries a chunk: a `DeliveryChunk` frame's envelope and one
    /// byte beside it.
    fn smallest_chunk_frame() -> NonZeroU64 {
        let envelope: u64 = Self::CHUNK_ENVELOPE_BYTES.arch_into();
        NonZeroU64::MIN
            .checked_add(envelope)
            .assured("a frame's envelope is the size of one archived frame, far below u64::MAX")
    }
}

/// The largest delivery chunk one `DeliveryChunk` frame carries within a frame bound of
/// `frame_bytes`, never more than one MiB, or `None` when the bound cannot hold the frame's
/// envelope and a byte beside it.
pub(in crate::application) fn largest_delivery_chunk_within(
    frame_bytes: u64,
) -> Option<NonZeroU32> {
    ConsumerEvent::largest_chunk_within(frame_bytes)
}

/// The smallest frame bound that carries a delivery chunk: a `DeliveryChunk` frame's envelope and
/// one byte beside it.
pub(in crate::application) fn smallest_delivery_chunk_frame() -> NonZeroU64 {
    ConsumerEvent::smallest_chunk_frame()
}

pub(in crate::application) struct ConsumerDelivery {
    pub(in crate::application) identity: Uuid,
    pub(in crate::application) reference: Uuid,
    pub(in crate::application) source: RelayName,
    pub(in crate::application) branch_fingerprint: Option<[u8; 32]>,
    pub(in crate::application) body: Bytes,
    pub(in crate::application) members: u32,
    pub(in crate::application) execution_now: Timestamp,
}

pub(in crate::application) struct OpenedConsumerRoute {
    pub(in crate::application) description: ClientEmitterDescription,
    pub(in crate::application) responder: ConsumerResponder,
    pub(in crate::application) deliveries: mpsc::UnboundedReceiver<ConsumerDelivery>,
}

/// Why [`ClientConsumerRouter::open`] attached no consumer.
pub(in crate::application) enum ConsumerOpenFailure {
    /// The consumer was refused, for the reason its client receives.
    Refused(EmitterOpenRefusal),
    /// The session that asked ended while the open waited for room for the consumer's window in
    /// this node's bulk pool. The open was put down at that point of rest, holding nothing, and no
    /// one is left to answer it.
    SessionEnded,
}

pub(in crate::application) enum ConsumerResponder {
    Local(ClientEmitterResponder),
    Forwarded(ForwardedResponder),
}

impl ConsumerResponder {
    pub(in crate::application) async fn answer(
        &self,
        reference: Uuid,
        answer: ClientEmitterAnswer,
    ) -> Result<(), ClientEmitterRefusal> {
        match self {
            Self::Local(responder) => responder.answer(reference, answer).await,
            Self::Forwarded(responder) => responder.answer(reference, answer).await,
        }
    }

    pub(in crate::application) fn close(&self) {
        match self {
            Self::Local(responder) => responder.close(),
            Self::Forwarded(responder) => responder.close(),
        }
    }
}

#[derive(Clone)]
pub(in crate::application) struct ClientConsumerRouter {
    settings: ClientLinkCapabilities,
    runtime: Runtime,
    interconnect: Transport,
    local_node: ClusterNodeName,
    /// What delivery chunk frames carry within this node's relay bounds.
    bounds: ClientLinkBounds,
}

impl ClientConsumerRouter {
    /// The router of a node whose stream frames carry what `bounds` says within its relay bounds.
    pub(in crate::application) fn new(
        runtime: Runtime,
        interconnect: Transport,
        local_node: ClusterNodeName,
        settings: ClientLinkCapabilities,
        bounds: ClientLinkBounds,
    ) -> Self {
        Self {
            settings,
            runtime,
            interconnect,
            local_node,
            bounds,
        }
    }

    pub(in crate::application) fn serve_links(
        &self,
        interconnect: &Transport,
    ) -> error_stack::Result<(), HandlerRegistrationError> {
        let runtime = self.runtime.clone();
        let settings = self.settings;
        // This node encodes every chunk it sends within its relay encoded limit.
        let largest_sent = self.bounds.largest_sent_chunk();
        interconnect.register_duplex_handler::<OpenConsumerStream, _, _>(
            move |context, request, items| {
                let runtime = runtime.clone();
                async move {
                    if context.peer_node_id() != &request.serving_node {
                        return Err(error_stack::Report::new(StreamHandlerError::new(
                            "consumer stream serving node does not match authenticated peer"
                                .to_string(),
                        )));
                    }
                    let (answers, received) = mpsc::channel(
                        usize::try_from(settings.consumer_answer_capacity().get())
                            .assured("validated native channel capacity"),
                    );
                    nervix_primitives::task::spawn(serve_owner(
                        runtime,
                        request,
                        items,
                        answers,
                        settings,
                        largest_sent,
                    ));
                    Ok(DuplexResponses::new(ReceiverStream::new(received).map(Ok)))
                }
            },
        )
    }

    /// Attaches a consumer to `emitter` on `owner`, the node that executes it. A consumer this node
    /// serves for another one first holds its window in this node's bulk pool, waiting for room;
    /// `session_ended` resolves once the session that asked has ended, which withdraws the open
    /// from that wait.
    pub(in crate::application) async fn open(
        &self,
        owner: &ClusterNodeName,
        domain: DomainName,
        emitter: EmitterName,
        expected_fields: Vec<SchemaField>,
        limits: ClientConsumerLimits,
        session_ended: impl Future<Output = ()>,
    ) -> Result<OpenedConsumerRoute, ConsumerOpenFailure> {
        if *owner == self.local_node {
            let (description, consumer) = self
                .runtime
                .open_client_consumer(
                    &domain,
                    &emitter,
                    &expected_fields,
                    limits.batches.get(),
                    limits.bytes,
                    false,
                )
                .await
                .map_err(|refusal| ConsumerOpenFailure::Refused(refusal_for(refusal)))?;
            let (responder, mut local) = consumer.split();
            let (deliveries, received) = mpsc::unbounded_channel();
            nervix_primitives::task::spawn(async move {
                while let Some(delivery) = local.recv().await {
                    let payload = delivery.payload;
                    let forwarded = ConsumerDelivery {
                        identity: payload.identity,
                        reference: delivery.reference,
                        source: payload.source,
                        branch_fingerprint: payload
                            .branch
                            .map(|branch| *branch.fingerprint().fingerprint()),
                        body: payload.body,
                        members: u32::try_from(payload.members)
                            .assured("client batch maximum is at most 65536"),
                        execution_now: payload.execution_now,
                    };
                    if deliveries.send(forwarded).is_err() {
                        break;
                    }
                }
            });
            return Ok(OpenedConsumerRoute {
                description,
                responder: ConsumerResponder::Local(responder),
                deliveries: received,
            });
        }
        // Peers rely on this node's committed relay batch bound, so the executing node splits a
        // delivery into chunks that a frame within it carries.
        let largest_chunk = self.bounds.largest_received_chunk();
        // Taken before the stream opens, while this open holds nothing else, and waiting for room
        // rather than refusing the consumer. The wait is a point of rest: when the session that
        // asked ends, the open is put down there, leaves the pool's line and holds nothing, so the
        // session's end waits for no consumer to close.
        let reserving = self
            .runtime
            .executor()
            .reserve(MemoryClass::Bulk, limits.bytes.get());
        let reserved = nervix_primitives::select! {
            biased;
            () = session_ended => {
                debug!(
                    %owner,
                    "the session ended while its forwarded consumer's open waited for room in this \
                     node's bulk pool"
                );
                return Err(ConsumerOpenFailure::SessionEnded);
            }
            reserved = reserving => reserved,
        };
        let window = match reserved {
            Ok(window) => window,
            Err(error) => {
                debug!(
                    %owner,
                    error = %format_args!("{error:#}"),
                    "a forwarded consumer's window could not be held in this node's bulk pool"
                );
                let refusal = match error.current_context() {
                    AdmissionError::ExceedsBudget { .. } => EmitterOpenRefusal::InvalidLimits,
                    _ => EmitterOpenRefusal::EndpointUnavailable,
                };
                return Err(ConsumerOpenFailure::Refused(refusal));
            }
        };
        let opening = OpenConsumerStream {
            serving_node: self.local_node.clone(),
            heartbeat: self.settings.announced_heartbeat(),
            domain,
            emitter,
            expected_fields,
            limits,
            largest_chunk,
        };
        let started = Instant::now();
        let deadline = started + self.settings.consumer_open_timeout();
        let stream = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(
                deadline,
                self.interconnect.open_duplex_stream(owner, opening),
            )
        )
        .await;
        let stream = match stream {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) => {
                debug!(
                    %owner,
                    elapsed = ?started.elapsed(),
                    error = %format_args!("{error:#}"),
                    "a forwarded consumer stream did not open"
                );
                return Err(ConsumerOpenFailure::Refused(
                    EmitterOpenRefusal::EndpointUnavailable,
                ));
            }
            Err(_) => {
                debug!(%owner, "opening a forwarded consumer stream outlived its deadline");
                return Err(ConsumerOpenFailure::Refused(
                    EmitterOpenRefusal::EndpointUnavailable,
                ));
            }
        };
        let (sender, mut receiver) = stream;
        let first = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline, receiver.next())
        )
        .await;
        let first = match first {
            Ok(Ok(Some(first))) => first,
            Ok(Ok(None)) => {
                debug!(%owner, "a forwarded consumer stream ended before its open was answered");
                return Err(ConsumerOpenFailure::Refused(
                    EmitterOpenRefusal::EndpointUnavailable,
                ));
            }
            Ok(Err(error)) => {
                debug!(
                    %owner,
                    error = %format_args!("{error:#}"),
                    "a forwarded consumer stream failed before its open was answered"
                );
                return Err(ConsumerOpenFailure::Refused(
                    EmitterOpenRefusal::EndpointUnavailable,
                ));
            }
            Err(_) => {
                debug!(%owner, "a forwarded consumer open outlived its deadline");
                return Err(ConsumerOpenFailure::Refused(
                    EmitterOpenRefusal::EndpointUnavailable,
                ));
            }
        };
        let (description, peer_heartbeat) = match first {
            ConsumerEvent::Opened {
                description,
                heartbeat,
            } => (description, heartbeat),
            ConsumerEvent::Refused(refusal) => {
                debug!(
                    %owner,
                    refusal = ?refusal,
                    elapsed = ?started.elapsed(),
                    "the executing node refused a forwarded consumer"
                );
                return Err(ConsumerOpenFailure::Refused(refusal_for(refusal)));
            }
            _ => {
                return Err(ConsumerOpenFailure::Refused(
                    EmitterOpenRefusal::EndpointUnavailable,
                ));
            }
        };
        debug!(
            %owner,
            elapsed = ?started.elapsed(),
            "a forwarded consumer attached on its executing node"
        );
        let (commands, incoming) = mpsc::unbounded_channel();
        let (deliveries, received) = mpsc::unbounded_channel();
        let bounds = DeliveryBounds {
            grant: limits.bytes,
            largest_chunk,
        };
        nervix_primitives::task::spawn(serve_forwarded(
            sender,
            receiver,
            incoming,
            deliveries,
            bounds,
            self.settings,
            peer_heartbeat,
        ));
        let responder = ConsumerResponder::Forwarded(ForwardedResponder {
            inner: Arc::new(ForwardedInner {
                commands,
                closed: AtomicBool::new(false),
                _window: window,
            }),
        });
        Ok(OpenedConsumerRoute {
            description,
            responder,
            deliveries: received,
        })
    }
}

fn refusal_for(refusal: ClientEmitterRefusal) -> EmitterOpenRefusal {
    match refusal {
        ClientEmitterRefusal::SchemaMismatch => EmitterOpenRefusal::SchemaMismatch,
        ClientEmitterRefusal::InvalidWindow => EmitterOpenRefusal::InvalidLimits,
        _ => EmitterOpenRefusal::EndpointUnavailable,
    }
}

enum ForwardedCommand {
    Settle {
        reference: Uuid,
        answer: ClientEmitterAnswer,
        reply: oneshot::Sender<Result<(), ClientEmitterRefusal>>,
    },
    Close,
}

pub(in crate::application) struct ForwardedResponder {
    inner: Arc<ForwardedInner>,
}

struct ForwardedInner {
    commands: mpsc::UnboundedSender<ForwardedCommand>,
    closed: AtomicBool,
    /// The consumer's window, held in this node's bulk pool for as long as the consumer is open.
    /// Every delivery this node relays for it is counted against the window, so relaying never
    /// waits for memory: a relay that waited could deadlock two nodes whose consumers read through
    /// each other, each pool full of deliveries waiting for the other node to relay them.
    _window: Reservation,
}

impl Drop for ForwardedInner {
    fn drop(&mut self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.commands
                .send(ForwardedCommand::Close)
                .means_shutdown("forwarded consumer stream");
        }
    }
}

impl ForwardedResponder {
    async fn answer(
        &self,
        reference: Uuid,
        answer: ClientEmitterAnswer,
    ) -> Result<(), ClientEmitterRefusal> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(ClientEmitterRefusal::Closed);
        }
        let (reply, received) = oneshot::channel();
        self.inner
            .commands
            .send(ForwardedCommand::Settle {
                reference,
                answer,
                reply,
            })
            .map_err(|_| ClientEmitterRefusal::Closed)?;
        received.await.unwrap_or(Err(ClientEmitterRefusal::Closed))
    }

    fn close(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            self.inner
                .commands
                .send(ForwardedCommand::Close)
                .means_shutdown("forwarded consumer stream");
        }
    }
}

/// Serves one consumer another node forwarded. This node sends chunks of at most `largest_sent`
/// bytes, what a frame within its relay encoded limit carries, and the serving node announced the
/// largest chunk a frame within its committed relay batch bound carries.
async fn serve_owner(
    runtime: Runtime,
    request: OpenConsumerStream,
    mut items: DuplexItems<ConsumerItem>,
    answers: mpsc::Sender<ConsumerEvent>,
    settings: ClientLinkCapabilities,
    largest_sent: NonZeroU32,
) {
    let largest_chunk = request.largest_chunk.min(largest_sent);
    // The window reserves nothing here: each delivery is charged to this node's bulk pool when the
    // emitter prepares it, until the application settles it.
    let opened = runtime
        .open_client_consumer(
            &request.domain,
            &request.emitter,
            &request.expected_fields,
            request.limits.batches.get(),
            request.limits.bytes,
            true,
        )
        .await;
    let (description, consumer) = match opened {
        Ok(opened) => opened,
        Err(refusal) => {
            debug!(
                domain = request.domain.as_str(),
                emitter = request.emitter.as_str(),
                serving_node = %request.serving_node,
                refusal = ?refusal,
                "refused a consumer another node forwarded"
            );
            answers
                .send(ConsumerEvent::Refused(refusal))
                .await
                .means_peer_left("consumer stream opener");
            return;
        }
    };
    if answers
        .send(ConsumerEvent::Opened {
            description,
            heartbeat: settings.announced_heartbeat(),
        })
        .await
        .is_err()
    {
        return;
    }
    debug!(
        domain = request.domain.as_str(),
        emitter = request.emitter.as_str(),
        serving_node = %request.serving_node,
        "attached a consumer another node forwarded"
    );
    let (responder, deliveries) = consumer.split();
    let mut forward = nervix_primitives::task::spawn(forward_deliveries(
        deliveries,
        answers.clone(),
        largest_chunk,
    ));
    let mut heartbeat = nervix_primitives::declare_timer!(
        silence,
        "Executing node's heartbeat on a consumer stream",
        nervix_primitives::time::interval(settings.heartbeat_interval())
    );
    heartbeat.set_missed_tick_behavior(nervix_primitives::time::MissedTickBehavior::Skip);
    let mut last_heard = Instant::now();
    let ended = loop {
        nervix_primitives::select! {
            item = items.next() => match item {
                Ok(Some(ChargedItem { item: ConsumerItem::Settle { key, reference, answer }, .. })) => {
                    last_heard = Instant::now();
                    let outcome = responder.answer(Uuid::from_bytes(reference), answer).await;
                    if answers.send(ConsumerEvent::Settled { key, outcome }).await.is_err() { break "the serving node stopped reading"; }
                }
                Ok(Some(ChargedItem { item: ConsumerItem::Heartbeat, .. })) => last_heard = Instant::now(),
                Ok(Some(ChargedItem { item: ConsumerItem::Close, .. })) => break "the serving node closed the consumer",
                Ok(None) => break "the serving node ended the stream",
                Err(_) => break "the stream failed",
            },
            _ = heartbeat.tick() => {
                if answers.send(ConsumerEvent::Heartbeat).await.is_err() {
                    break "the serving node stopped reading";
                }
            }
            () = nervix_primitives::declare_timer!(silence, "Ends the stream when the serving node is silent", nervix_primitives::time::sleep_until(last_heard + request.heartbeat.silence_limit())) => break "the serving node fell silent",
            _ = &mut forward => break "the emitter endpoint ended",
        }
    };
    debug!(
        domain = request.domain.as_str(),
        emitter = request.emitter.as_str(),
        serving_node = %request.serving_node,
        ended,
        "detached a consumer another node forwarded"
    );
    forward.abort();
    responder.close();
}

/// Sends each delivery's header and then its bytes in chunks of at most `largest_chunk` bytes.
async fn forward_deliveries(
    mut deliveries: mpsc::UnboundedReceiver<ClientEmitterDelivery>,
    answers: mpsc::Sender<ConsumerEvent>,
    largest_chunk: NonZeroU32,
) {
    let chunk_bytes: usize = largest_chunk.get().arch_into();
    while let Some(delivery) = deliveries.recv().await {
        let payload = delivery.payload;
        let Ok(bytes) = u32::try_from(payload.body.len()) else {
            break;
        };
        let event = ConsumerEvent::DeliveryStart {
            identity: *payload.identity.as_bytes(),
            reference: *delivery.reference.as_bytes(),
            source: payload.source,
            branch_fingerprint: payload
                .branch
                .map(|branch| *branch.fingerprint().fingerprint()),
            members: u32::try_from(payload.members)
                .assured("client batch maximum is at most 65536"),
            execution_now: payload.execution_now,
            bytes,
        };
        if answers.send(event).await.is_err() {
            return;
        }
        let chunks = payload.body.chunks(chunk_bytes).collect::<Vec<_>>();
        for (index, chunk) in chunks.iter().enumerate() {
            if answers
                .send(ConsumerEvent::DeliveryChunk {
                    bytes: chunk.to_vec(),
                    last: index + 1 == chunks.len(),
                })
                .await
                .is_err()
            {
                return;
            }
        }
    }
    answers
        .send(ConsumerEvent::Ended)
        .await
        .means_peer_left("consumer stream receiver");
}

struct Assembly {
    identity: Uuid,
    reference: Uuid,
    source: RelayName,
    branch_fingerprint: Option<[u8; 32]>,
    members: u32,
    execution_now: Timestamp,
    expected: usize,
    bytes: Vec<u8>,
}

/// What the serving node holds a forwarded consumer's deliveries to.
#[derive(Debug, Clone, Copy)]
struct DeliveryBounds {
    /// The consumer's granted bytes, which no delivery exceeds.
    grant: NonZeroU64,
    /// The largest chunk the serving node announced it takes in one frame.
    largest_chunk: NonZeroU32,
}

async fn serve_forwarded(
    sender: nervix_interconnect::DuplexSender<OpenConsumerStream>,
    mut receiver: nervix_interconnect::DuplexReceiver<OpenConsumerStream>,
    mut commands: mpsc::UnboundedReceiver<ForwardedCommand>,
    deliveries: mpsc::UnboundedSender<ConsumerDelivery>,
    bounds: DeliveryBounds,
    settings: ClientLinkCapabilities,
    peer_heartbeat: AnnouncedLinkHeartbeat,
) {
    let largest_chunk: usize = bounds.largest_chunk.get().arch_into();
    let (outbound, mut queued) = mpsc::channel::<ConsumerItem>(
        usize::try_from(settings.consumer_writer_capacity().get())
            .assured("validated native writer capacity"),
    );
    let mut writer = nervix_primitives::task::spawn(async move {
        let mut sender = sender;
        while let Some(item) = queued.recv().await {
            if sender.send(item).await.is_err() {
                break;
            }
        }
    });
    let mut pending =
        ahash::HashMap::<u64, oneshot::Sender<Result<(), ClientEmitterRefusal>>>::default();
    let mut next_key = 1_u64;
    let mut assembly: Option<Assembly> = None;
    let mut heartbeat = nervix_primitives::declare_timer!(
        silence,
        "Serving node's heartbeat on a consumer stream",
        nervix_primitives::time::interval(settings.heartbeat_interval())
    );
    heartbeat.set_missed_tick_behavior(nervix_primitives::time::MissedTickBehavior::Skip);
    let mut last_heard = Instant::now();
    let ended = loop {
        nervix_primitives::select! {
            event = receiver.next() => {
                let event = match event {
                    Ok(Some(event)) => event,
                    Ok(None) => break "the executing node ended the stream",
                    Err(_) => break "the stream failed",
                };
                last_heard = Instant::now();
                match event {
                    ConsumerEvent::DeliveryStart { identity, reference, source, branch_fingerprint,
                        members, execution_now, bytes } => {
                        if assembly.is_some() || bytes == 0 || u64::from(bytes) > bounds.grant.get() { break "a delivery broke the stream contract"; }
                        assembly = Some(Assembly {
                            identity: Uuid::from_bytes(identity), reference: Uuid::from_bytes(reference),
                            source, branch_fingerprint, members, execution_now,
                            expected: usize::try_from(bytes)
                                .assured("a u32 IPC payload length fits in server usize"),
                            bytes: Vec::with_capacity(usize::try_from(bytes)
                                .assured("a u32 IPC payload length fits in server usize")),
                        });
                    }
                    ConsumerEvent::DeliveryChunk { bytes, last } => {
                        let Some(current) = assembly.as_mut() else { break "a delivery broke the stream contract"; };
                        if bytes.is_empty() || bytes.len() > largest_chunk
                            || current.bytes.len().checked_add(bytes.len())
                                .is_none_or(|total| total > current.expected)
                        { break "a delivery broke the stream contract"; }
                        current.bytes.extend_from_slice(&bytes);
                        if last {
                            let Some(current) = assembly.take() else { break "a delivery broke the stream contract"; };
                            if current.bytes.len() != current.expected { break "a delivery broke the stream contract"; }
                            if deliveries.send(ConsumerDelivery {
                                identity: current.identity, reference: current.reference,
                                source: current.source, branch_fingerprint: current.branch_fingerprint,
                                body: Bytes::from(current.bytes), members: current.members,
                                execution_now: current.execution_now,
                            }).is_err() { break "the session stopped reading"; }
                        }
                    }
                    ConsumerEvent::Settled { key, outcome } => {
                        if let Some(reply) = pending.remove(&key) {
                            reply.send(outcome).means_peer_left("forwarded settlement requester");
                        }
                    }
                    ConsumerEvent::Ended => break "the emitter endpoint ended",
                    ConsumerEvent::Heartbeat => {},
                    ConsumerEvent::Opened { .. } | ConsumerEvent::Refused(_) => break "the executing node broke the stream contract",
                }
            }
            command = commands.recv() => match command {
                Some(ForwardedCommand::Settle { reference, answer, reply }) => {
                    let key = next_key;
                    next_key = next_key.checked_add(1)
                        .verified("one consumer cannot settle u64::MAX batches in one stream");
                    if outbound.try_send(ConsumerItem::Settle {
                        key, reference: *reference.as_bytes(), answer,
                    }).is_err() {
                        reply.send(Err(ClientEmitterRefusal::Closed))
                            .means_peer_left("forwarded settlement requester");
                        break "the stream stopped taking settlements";
                    }
                    pending.insert(key, reply);
                }
                Some(ForwardedCommand::Close) | None => {
                    outbound.try_send(ConsumerItem::Close)
                        .discarded("the stream is closing even if its close frame cannot be queued");
                    break "the session closed the consumer";
                }
            },
            _ = heartbeat.tick() => {
                if outbound.is_closed() {
                    break "the stream stopped taking items";
                }
                outbound.try_send(ConsumerItem::Heartbeat)
                    .discarded("a missed best-effort heartbeat is detected by peer silence");
            }
            () = nervix_primitives::declare_timer!(silence, "Ends the stream when the executing node is silent", nervix_primitives::time::sleep_until(last_heard + peer_heartbeat.silence_limit())) => break "the executing node fell silent",
            _ = &mut writer => break "the stream stopped taking items",
        }
    };
    debug!(ended, "a forwarded consumer stream ended");
    writer.abort();
    // Dropping the delivery sender ends the session's reads. The owner detaches the consumer and
    // reassigns every unsettled attempt when this duplex stream ends.
}

#[cfg(test)]
#[path = "client_consumers_properties.rs"]
mod properties;
