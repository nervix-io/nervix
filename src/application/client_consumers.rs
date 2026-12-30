//! Routes a client emitter consumer to the node executing its emitter.
//!
//! Layer: edges.
//! - **Owns.** The local attachment or authenticated interconnect stream for one consumer,
//!   forwarding its Arrow attempts in chunks one frame within both nodes' relay bounds carries,
//!   which each node's startup preflight checked carry a chunk, asking the delivery owner or the
//!   executing node for each attempt only once the client took the one before, its settlement,
//!   withdrawing what waits for the client once the consumer ends, and detaching it when either
//!   peer disappears.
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
use nervix_execution::{HeldBytes, HeldLine};
use nervix_interconnect::{
    ChargedItem, DuplexItems, DuplexResponses, HandlerRegistrationError, InterconnectDuplexRequest,
    PoolClass, RequestSubquota, StreamHandlerError, Transport,
};
use nervix_models::{
    AnnouncedLinkHeartbeat, ClientConsumerLimits, ClientLinkCapabilities, ClusterNodeName,
    DomainName, DomainNodeRef, DomainNodeUnitRef, EmitterName, HeldMemoryHolder, ModelKind,
    RelayName, SchemaField, Timestamp,
};
use nervix_primitives::{
    stream::wrappers::ReceiverStream,
    sync::{
        Arc, CancellationToken, Mutex as AsyncMutex, StdArc, StdWeak,
        atomic::{AtomicBool, Ordering},
        mpsc, oneshot,
    },
    time::Instant,
};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use tracing::debug;
use uuid::Uuid;

use super::{client_endpoint_availability::LinkSince, client_link_bounds::ClientLinkBounds};
use crate::runtime::{
    ClientEmitterAnswer, ClientEmitterAttempts, ClientEmitterDelivery, ClientEmitterDescription,
    ClientEmitterRefusal, ClientEmitterResponder, Runtime,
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

/// How many deliveries a consumer holds that its client has not read. A serving node asks the
/// executing node for the next delivery as soon as its client takes this one, so a client that
/// reads at a steady pace finds the next delivery waiting, and the serving node holds one delivery
/// per consumer, never the consumer's window.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a serving node relays one delivery ahead of its client's reads, the consumer \
                  stream contract Cluster Interconnect states"
    )
)]
const DELIVERIES_AHEAD: usize = 1;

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
    /// Asks for the next delivery. The serving node asks again only once its client took the
    /// delivery this one brought, so at most one is asked for and not yet sent whole.
    Fetch,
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
    /// The deliveries the client reads, at most [`DELIVERIES_AHEAD`] waiting at a time, and none
    /// once the consumer ended.
    pub(in crate::application) deliveries: ConsumerDeliveries,
}

/// What a consumer's client reads: the deliveries its route handed it, at most
/// [`DELIVERIES_AHEAD`] waiting, and the consumer's end, after which it reads nothing more.
pub(in crate::application) struct ConsumerDeliveries {
    queue: StdArc<DeliveryQueue>,
}

/// The deliveries waiting for one consumer's client, which its route and its session share.
struct DeliveryQueue {
    /// The deliveries handed to the client that it has not read, which one read at a time takes.
    waiting: AsyncMutex<mpsc::Receiver<ConsumerDelivery>>,
    /// Cancelled once the consumer ended.
    ended: CancellationToken,
}

/// Where a consumer's route hands deliveries to its client.
struct DeliveryHandoff {
    /// The client's queue, with room for [`DELIVERIES_AHEAD`].
    sender: mpsc::Sender<ConsumerDelivery>,
    /// The queue itself, to withdraw what waits there once the consumer ended. The route holds it
    /// weakly, so a client that is gone closes the queue for the route.
    queue: StdWeak<DeliveryQueue>,
    /// The queue's end, which `ended` of [`delivery_queue`] also cancels.
    ended: CancellationToken,
}

/// A queue for a consumer's client and the handoff its route fills it through. The client reads
/// nothing more once `ended` or the handoff's own end is cancelled.
fn delivery_queue(ended: CancellationToken) -> (DeliveryHandoff, ConsumerDeliveries) {
    let (sender, waiting) = mpsc::channel(DELIVERIES_AHEAD);
    let queue = StdArc::new(DeliveryQueue {
        waiting: AsyncMutex::new(waiting),
        ended: ended.clone(),
    });
    let handoff = DeliveryHandoff {
        sender,
        queue: StdArc::downgrade(&queue),
        ended,
    };
    (handoff, ConsumerDeliveries { queue })
}

impl ConsumerDeliveries {
    /// The next delivery handed to the client, or `None` once the consumer ended, also when a
    /// delivery waited for the client then: its owner took it back with the consumer.
    pub(in crate::application) async fn next(&self) -> Option<ConsumerDelivery> {
        let queue = &self.queue;
        let mut waiting = queue.waiting.lock().await;
        let delivery = nervix_primitives::select! {
            biased;
            () = queue.ended.cancelled() => None,
            delivery = waiting.recv() => delivery,
        };
        delivery.filter(|_| !queue.ended.is_cancelled())
    }

    /// Whether the consumer ended, after which no settlement of its attempts can take effect.
    pub(in crate::application) fn has_ended(&self) -> bool {
        self.queue.ended.is_cancelled()
    }
}

impl DeliveryHandoff {
    /// Ends the consumer for its client: the client's reads return nothing more, and the delivery
    /// waiting for it is dropped now rather than at its next read, so its bytes do not outlive the
    /// attempt its owner took back.
    async fn end(self) {
        let Self {
            sender,
            queue,
            ended,
        } = self;
        ended.cancel();
        drop(sender);
        let Some(queue) = queue.upgrade() else {
            return;
        };
        // A read holding the queue sees the end and lets it go.
        let mut waiting = queue.waiting.lock().await;
        waiting.close();
        while let Ok(withdrawn) = waiting.try_recv() {
            nervix_primitives::task::consume_budget().await;
            drop(withdrawn);
        }
    }
}

/// The delivery a client reads for one attempt the delivery owner handed out.
fn consumer_delivery(attempt: ClientEmitterDelivery) -> ConsumerDelivery {
    let payload = attempt.payload;
    ConsumerDelivery {
        identity: payload.identity,
        reference: attempt.reference,
        source: payload.source,
        branch_fingerprint: payload
            .branch
            .map(|branch| *branch.fingerprint().fingerprint()),
        body: payload.body,
        members: u32::try_from(payload.members).assured("client batch maximum is at most 65536"),
        execution_now: payload.execution_now,
    }
}

/// Hands the attempts of a consumer on the emitter's own node to its client. It asks the delivery
/// owner for the next attempt only once the client's queue has room for it, so it never holds one
/// itself, and once the consumer ended it withdraws what waits for the client.
async fn route_local(mut attempts: ClientEmitterAttempts, handoff: DeliveryHandoff) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let place = nervix_primitives::select! {
            biased;
            () = handoff.ended.cancelled() => break,
            place = handoff.sender.reserve() => match place {
                Ok(place) => place,
                // The session stopped reading the consumer.
                Err(_) => break,
            },
        };
        let Some(attempt) = attempts.next().await else {
            break;
        };
        place.send(consumer_delivery(attempt));
    }
    handoff.end().await;
}

/// Why [`ClientConsumerRouter::open`] attached no consumer.
pub(in crate::application) enum ConsumerOpenFailure {
    /// The node that executes the emitter refused the consumer, for the reason its client
    /// receives; this node's own runtime when it is that node.
    Refused(EmitterOpenRefusal),
    /// The consumer's stream to the node that executes the emitter could not open, or ended
    /// before that node answered.
    LinkEnded(LinkSince),
    /// The node that executes the emitter did not answer within the open's deadline.
    Unanswered,
    /// The session that asked ended while the open waited for the node that executes the emitter
    /// to open the consumer's stream or answer it. The open was put down there, holding nothing,
    /// and no one is left to answer it.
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
    /// serves for another one sets nothing aside here and waits only for that node; `session_ended`
    /// resolves once the session that asked has ended, which withdraws the open from that wait.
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
            let (responder, attempts) = consumer.split();
            // The client reads nothing more once the delivery owner ends the consumer.
            let (handoff, deliveries) = delivery_queue(attempts.ended().child_token());
            nervix_primitives::task::spawn(route_local(attempts, handoff));
            return Ok(OpenedConsumerRoute {
                description,
                responder: ConsumerResponder::Local(responder),
                deliveries,
            });
        }
        // Peers rely on this node's committed relay batch bound, so the executing node splits a
        // delivery into chunks that a frame within it carries.
        let largest_chunk = self.bounds.largest_received_chunk();
        let read = DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, &emitter);
        let opening = OpenConsumerStream {
            serving_node: self.local_node.clone(),
            heartbeat: self.settings.announced_heartbeat(),
            domain,
            emitter,
            expected_fields,
            limits,
            largest_chunk,
        };
        // The open sets nothing aside on this node and waits only for the executing node. When the
        // session that asked ends meanwhile, the open is put down there, holding nothing, so the
        // session's end waits for no other node.
        let attaching = self.attach_forwarded(owner, opening);
        let attached = nervix_primitives::select! {
            biased;
            () = session_ended => {
                debug!(
                    %owner,
                    "the session ended while its forwarded consumer's open waited for the executing \
                     node"
                );
                return Err(ConsumerOpenFailure::SessionEnded);
            }
            attached = attaching => attached,
        };
        let AttachedStream {
            sender,
            receiver,
            description,
            peer_heartbeat,
        } = attached?;
        let (commands, incoming) = mpsc::unbounded_channel();
        // The client reads nothing more once the stream ends, which the relay announces.
        let (handoff, deliveries) = delivery_queue(CancellationToken::new());
        // The executing node retains no delivery larger than its batch maximum, and the window the
        // consumer was granted holds that maximum.
        let bounds = DeliveryBounds {
            largest_delivery: limits.bytes.get().min(description.maximum_payload_bytes),
            largest_chunk,
        };
        let emitted = self
            .runtime
            .unit_memory(&DomainNodeUnitRef::single(read))
            .line(HeldMemoryHolder::Emitters);
        nervix_primitives::task::spawn(serve_forwarded(
            sender,
            receiver,
            incoming,
            DeliveryRelay::new(handoff, bounds, emitted),
            self.settings,
            peer_heartbeat,
        ));
        let responder = ConsumerResponder::Forwarded(ForwardedResponder {
            inner: Arc::new(ForwardedInner {
                commands,
                closed: AtomicBool::new(false),
            }),
        });
        Ok(OpenedConsumerRoute {
            description,
            responder,
            deliveries,
        })
    }

    /// Opens the consumer's stream to `owner`, the node that executes its emitter, and waits for
    /// that node to attach the consumer, both within the consumer open timeout.
    async fn attach_forwarded(
        &self,
        owner: &ClusterNodeName,
        opening: OpenConsumerStream,
    ) -> Result<AttachedStream, ConsumerOpenFailure> {
        // The link is read before the stream opens, so a connection established after a failure
        // ends the wait of the refusal that failure causes.
        let link = LinkSince::subscribe(&self.interconnect, owner, PoolClass::Relay);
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
                return Err(ConsumerOpenFailure::LinkEnded(link));
            }
            Err(_) => {
                debug!(%owner, "opening a forwarded consumer stream outlived its deadline");
                return Err(ConsumerOpenFailure::Unanswered);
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
                return Err(ConsumerOpenFailure::LinkEnded(link));
            }
            Ok(Err(error)) => {
                debug!(
                    %owner,
                    error = %format_args!("{error:#}"),
                    "a forwarded consumer stream failed before its open was answered"
                );
                return Err(ConsumerOpenFailure::LinkEnded(link));
            }
            Err(_) => {
                debug!(%owner, "a forwarded consumer open outlived its deadline");
                return Err(ConsumerOpenFailure::Unanswered);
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
        Ok(AttachedStream {
            sender,
            receiver,
            description,
            peer_heartbeat,
        })
    }
}

/// A forwarded consumer's stream once the node that executes its emitter attached it.
struct AttachedStream {
    sender: nervix_interconnect::DuplexSender<OpenConsumerStream>,
    receiver: nervix_interconnect::DuplexReceiver<OpenConsumerStream>,
    description: ClientEmitterDescription,
    peer_heartbeat: AnnouncedLinkHeartbeat,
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
    // The window reserves nothing here: each delivery is charged as Emitting work when the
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
    let (responder, attempts) = consumer.split();
    let consumer_ended = attempts.ended();
    // The serving node asks for one delivery at a time, and for the next only once its client took
    // the last one.
    let (fetches, fetched) = mpsc::channel(DELIVERIES_AHEAD);
    let mut forward = nervix_primitives::task::spawn(forward_deliveries(
        attempts,
        fetched,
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
                Ok(Some(ChargedItem { item: ConsumerItem::Fetch, .. })) => {
                    last_heard = Instant::now();
                    match fetches.try_send(()) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(())) => {
                            break "the serving node asked for a delivery before it took the last one";
                        }
                        Err(mpsc::error::TrySendError::Closed(())) => break "the consumer's deliveries ended",
                    }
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
            () = consumer_ended.cancelled() => break "the emitter ended the consumer",
            _ = &mut forward => break "the consumer's deliveries ended",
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
    if consumer_ended.is_cancelled() {
        // The serving node drops the delivery its client has not read as soon as it learns of the
        // end, whether or not it asked for one.
        answers
            .try_send(ConsumerEvent::Ended)
            .discarded("the end of the stream tells the serving node as well");
    }
    responder.close();
}

/// Sends each delivery the serving node asks for: its header and then its bytes in chunks of at
/// most `largest_chunk` bytes. Until it is asked for, a delivery stays on this node, retained by
/// its emitter as every attempt is until the application settles it. It returns once the
/// consumer ended, which the stream's owner announces.
async fn forward_deliveries(
    mut attempts: ClientEmitterAttempts,
    mut fetches: mpsc::Receiver<()>,
    answers: mpsc::Sender<ConsumerEvent>,
    largest_chunk: NonZeroU32,
) {
    let chunk_bytes: usize = largest_chunk.get().arch_into();
    loop {
        nervix_primitives::task::consume_budget().await;
        if fetches.recv().await.is_none() {
            // The stream ended, and nothing will be asked for again.
            return;
        }
        let Some(delivery) = attempts.next().await else {
            return;
        };
        let payload = delivery.payload;
        let Ok(bytes) = u32::try_from(payload.body.len()) else {
            return;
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
}

/// What the head of a delivery announces before its chunks.
struct DeliveryHead {
    identity: Uuid,
    reference: Uuid,
    source: RelayName,
    branch_fingerprint: Option<[u8; 32]>,
    members: u32,
    execution_now: Timestamp,
    bytes: u32,
}

struct Assembly {
    identity: Uuid,
    reference: Uuid,
    source: RelayName,
    branch_fingerprint: Option<[u8; 32]>,
    members: u32,
    execution_now: Timestamp,
    expected: usize,
    body: ForwardedBody,
}

/// The body of a delivery this node keeps for the client of a forwarded consumer: a copy of its own,
/// which counts for the emitter from the moment it is allocated until the client's session has
/// sent it.
struct ForwardedBody {
    bytes: Vec<u8>,
    _held: HeldBytes,
}

impl AsRef<[u8]> for ForwardedBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Assembly {
    fn into_delivery(self) -> ConsumerDelivery {
        ConsumerDelivery {
            identity: self.identity,
            reference: self.reference,
            source: self.source,
            branch_fingerprint: self.branch_fingerprint,
            body: Bytes::from_owner(self.body),
            members: self.members,
            execution_now: self.execution_now,
        }
    }
}

/// What the serving node holds a forwarded consumer's deliveries to.
#[derive(Debug, Clone, Copy)]
struct DeliveryBounds {
    /// The largest delivery the executing node sends: its emitter's batch maximum, which the
    /// window the consumer was granted holds.
    largest_delivery: u64,
    /// The largest chunk the serving node announced it takes in one frame.
    largest_chunk: NonZeroU32,
}

/// The deliveries a serving node relays for one forwarded consumer: the one it puts together from
/// the stream's chunks, and the one its client has not read yet.
///
/// It asks the executing node for one delivery at a time, and for the next only once the client
/// took the last one, with the place that delivery takes reserved meanwhile. So it holds at most
/// [`DELIVERIES_AHEAD`] delivery its client has not read, never the consumer's window, and it never
/// stops reading the stream while its client is slow: the stream also carries the answers to the
/// client's settlements, and its unread bytes would hold up the other streams of its connection.
/// Once the stream ends, so has the consumer, and the relay withdraws what waits for the client.
struct DeliveryRelay {
    /// Where the session reads the consumer's deliveries, with room for [`DELIVERIES_AHEAD`].
    session: DeliveryHandoff,
    bounds: DeliveryBounds,
    /// The emitter's line, which shows what this node keeps of each delivery.
    emitted: HeldLine,
    /// The place reserved for the delivery asked for, until that delivery arrives whole.
    asked: Option<mpsc::OwnedPermit<ConsumerDelivery>>,
    assembly: Option<Assembly>,
}

/// Why a [`DeliveryRelay`] stops relaying.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayEnd {
    /// The executing node sent a delivery its stream does not allow: one not asked for, larger
    /// than its bounds, or cut short.
    BrokenContract,
    /// The session stopped reading the consumer's deliveries.
    SessionGone,
}

impl RelayEnd {
    fn reason(self) -> &'static str {
        match self {
            Self::BrokenContract => "a delivery broke the stream contract",
            Self::SessionGone => "the session stopped reading",
        }
    }
}

impl DeliveryRelay {
    fn new(session: DeliveryHandoff, bounds: DeliveryBounds, emitted: HeldLine) -> Self {
        Self {
            session,
            bounds,
            emitted,
            asked: None,
            assembly: None,
        }
    }

    /// Whether the relay waits for a place to ask for the next delivery.
    fn waits_to_ask(&self) -> bool {
        self.asked.is_none()
    }

    /// A place for the next delivery: at once while nothing waits for the client to read it,
    /// otherwise once the client takes what waits. It borrows nothing of the relay, so the relay's
    /// owner can wait for it beside the stream, and putting the wait down, as the owner does
    /// whenever something else comes first, leaves nothing behind.
    ///
    /// It waits with a borrowed reservation and takes the owned one only once the place is free,
    /// without waiting. Shuttle's modeled channel counts the sender of an owned reservation from
    /// the moment its wait starts and keeps that count when the wait is put down, so a channel the
    /// relay once waited on that way would never close for its client.
    fn place(
        &self,
    ) -> impl Future<Output = Result<mpsc::OwnedPermit<ConsumerDelivery>, RelayEnd>> + use<> {
        let session = self.session.sender.clone();
        async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                match session.clone().try_reserve_owned() {
                    Ok(place) => return Ok(place),
                    Err(mpsc::error::TrySendError::Closed(_)) => return Err(RelayEnd::SessionGone),
                    Err(mpsc::error::TrySendError::Full(_)) => {}
                }
                // The client has not taken what waits there yet. The relay is the only sender, so
                // the place this wait sees free is still free when the loop takes it.
                match session.reserve().await {
                    Ok(free) => drop(free),
                    Err(_) => return Err(RelayEnd::SessionGone),
                }
            }
        }
    }

    /// Records that the next delivery is asked for, to arrive into `place`.
    fn ask(&mut self, place: mpsc::OwnedPermit<ConsumerDelivery>) {
        self.asked = Some(place);
    }

    /// Starts putting together the delivery `head` announces, which must be the one asked for.
    fn start(&mut self, head: DeliveryHead) -> Result<(), RelayEnd> {
        if self.asked.is_none()
            || self.assembly.is_some()
            || head.bytes == 0
            || u64::from(head.bytes) > self.bounds.largest_delivery
        {
            return Err(RelayEnd::BrokenContract);
        }
        let expected =
            usize::try_from(head.bytes).assured("a u32 IPC payload length fits in server usize");
        self.assembly = Some(Assembly {
            identity: head.identity,
            reference: head.reference,
            source: head.source,
            branch_fingerprint: head.branch_fingerprint,
            members: head.members,
            execution_now: head.execution_now,
            expected,
            body: ForwardedBody {
                _held: self.emitted.hold(u64::from(head.bytes)),
                bytes: Vec::with_capacity(expected),
            },
        });
        Ok(())
    }

    /// Adds a chunk to the delivery being put together. Its last chunk hands the delivery to the
    /// client, into the place reserved when it was asked for.
    fn chunk(&mut self, bytes: Vec<u8>, last: bool) -> Result<(), RelayEnd> {
        let largest_chunk: usize = self.bounds.largest_chunk.get().arch_into();
        let Some(current) = self.assembly.as_mut() else {
            return Err(RelayEnd::BrokenContract);
        };
        if bytes.is_empty()
            || bytes.len() > largest_chunk
            || current
                .body
                .bytes
                .len()
                .checked_add(bytes.len())
                .is_none_or(|total| total > current.expected)
        {
            return Err(RelayEnd::BrokenContract);
        }
        current.body.bytes.extend_from_slice(&bytes);
        if !last {
            return Ok(());
        }
        let complete = self
            .assembly
            .take()
            .verified("the chunk above extended the delivery being put together");
        if complete.body.bytes.len() != complete.expected {
            return Err(RelayEnd::BrokenContract);
        }
        let place = self
            .asked
            .take()
            .verified("a delivery is put together only once it was asked for");
        if self.session.sender.is_closed() {
            return Err(RelayEnd::SessionGone);
        }
        drop(place.send(complete.into_delivery()));
        Ok(())
    }

    /// Ends the consumer for its client once the stream ended: the executing node took back every
    /// attempt the consumer held, so the client reads nothing more, and the delivery that waits for
    /// it and the one being put together are dropped now.
    async fn end(self) {
        let Self {
            session,
            asked,
            assembly,
            ..
        } = self;
        drop(asked);
        drop(assembly);
        session.end().await;
    }
}

async fn serve_forwarded(
    sender: nervix_interconnect::DuplexSender<OpenConsumerStream>,
    mut receiver: nervix_interconnect::DuplexReceiver<OpenConsumerStream>,
    mut commands: mpsc::UnboundedReceiver<ForwardedCommand>,
    mut relay: DeliveryRelay,
    settings: ClientLinkCapabilities,
    peer_heartbeat: AnnouncedLinkHeartbeat,
) {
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
                        let head = DeliveryHead {
                            identity: Uuid::from_bytes(identity), reference: Uuid::from_bytes(reference),
                            source, branch_fingerprint, members, execution_now, bytes,
                        };
                        if let Err(end) = relay.start(head) { break end.reason(); }
                    }
                    ConsumerEvent::DeliveryChunk { bytes, last } => {
                        if let Err(end) = relay.chunk(bytes, last) { break end.reason(); }
                    }
                    ConsumerEvent::Settled { key, outcome } => {
                        if let Some(reply) = pending.remove(&key) {
                            reply.send(outcome).means_peer_left("forwarded settlement requester");
                        }
                    }
                    ConsumerEvent::Ended => break "the executing node ended the consumer",
                    ConsumerEvent::Heartbeat => {},
                    ConsumerEvent::Opened { .. } | ConsumerEvent::Refused(_) => break "the executing node broke the stream contract",
                }
            }
            place = relay.place(), if relay.waits_to_ask() => match place {
                Ok(place) => {
                    if outbound.try_send(ConsumerItem::Fetch).is_err() {
                        break "the stream stopped taking items";
                    }
                    relay.ask(place);
                }
                Err(end) => break end.reason(),
            },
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
    // The owner detaches the consumer and offers every unsettled attempt again once this duplex
    // stream ends, so the client reads nothing that waited for it.
    relay.end().await;
}

#[cfg(test)]
#[path = "client_consumers_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "client_consumers_properties.rs"]
mod properties;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the production relay of a forwarded consumer's deliveries"
    )
)]
#[path = "client_consumers_shuttle_tests.rs"]
mod shuttle_tests;
