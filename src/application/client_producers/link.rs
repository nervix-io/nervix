//! The ordered link that carries forwarded producers between a serving node and the node that
//! executes their client ingestor.
//!
//! Layer: edges.
//!
//! - **Owns.** The one duplex stream a serving node keeps to each owning node while producers use
//!   it, the frames it carries in each direction, the link-local key of every forwarded producer,
//!   the largest batch one frame carries within each node's relay bound, the clearance the serving
//!   node gives each forwarded batch before the owning node may admit it, the heartbeat each end
//!   sends while idle, and ending every producer of a link that fails or falls silent.
//! - **Depends on.** The interconnect's ordered duplex streams and the runtime's client ingestor
//!   endpoints on the owning side.
//! - **Must not know.** Sessions, the session wire, or how a batch is decoded or admitted.
//!
//! Every producer a serving node forwards to one owning node shares that node's link, so forwarding
//! holds one relay stream per peer however many producers use it. Frames of one producer keep
//! their order in both directions: its open precedes its batches, and its outcomes, admission
//! changes and end follow the owning node's answer to its open.
//!
//! A frame above the serving node's relay encoded limit or the owning node's committed relay batch
//! bound would end the link with every producer on it. So the serving node asks for no batch
//! larger than a `Submit` frame within its own limit carries, the owning node grants none larger
//! than one within its bound carries, and the serving node answers a batch above the grant itself,
//! as the owning node would, without sending it.
//!
//! The owning node admits a forwarded batch only once the serving node cleared it: when the
//! batch's turn comes it sends `Admitting`, and the serving node records that the batch may now be
//! admitted before it answers `Clear`. A link neither end hears from within the silence limit is
//! treated as lost. The serving node then answers every batch it never cleared as not admitted,
//! since the owning node cannot have admitted it, and ends every producer of the link as
//! `OwnerLost`, which leaves only the cleared batches of unknown outcome; the owning node detaches
//! them, and admitted work continues in its graph.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU64, time::Duration};

use ahash::{HashMap, RandomState};
use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::Report;
use futures_util::StreamExt as _;
use meticulous::ResultExt as _;
use nervix_interconnect::{
    ChargedItem, DuplexItems, DuplexResponses, DuplexSender, HandlerRegistrationError,
    InterconnectDuplexRequest, PoolClass, RequestSubquota, StreamHandlerError, Transport,
};
use nervix_models::{
    AnnouncedLinkHeartbeat, ClientBatchDefect, ClientLinkCapabilities, ClientProducerAdmission,
    ClientProducerDescription, ClientProducerEndReason, ClientProducerLimits,
    ClientProducerRefusal, ClientSubmissionOutcome, ClientSubmissionRefusal, ClusterNodeName,
    DomainName, IngestorName, SchemaField, UserName,
};
use nervix_primitives::{
    collections::DashMap,
    stream::wrappers::ReceiverStream,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc, oneshot, watch,
    },
    time::{Instant, MissedTickBehavior},
};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use tracing::debug;

use super::{OpenedRoute, ProducerOpen, ProducerRoute, RouteEnded};
use crate::runtime::{
    ClientProducerEvent, ClientProducerEvents, ClientProducerHandle, ClientProducerOpenRequest,
    ClientProducerRetention, ClientSubmissionId, OpenedClientProducer, Runtime,
};

/// Opens the link a serving node keeps to one owning node.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct OpenClientProducerLink {
    /// The node that opens the link, which the owning node checks against the peer it
    /// authenticated.
    serving_node: ClusterNodeName,
    heartbeat: AnnouncedLinkHeartbeat,
}

impl InterconnectDuplexRequest for OpenClientProducerLink {
    type Item = ClientProducerLinkItem;
    type Response = ClientProducerLinkEvent;

    const NAME: &'static str = "client_producer_link";
    const CLASS: PoolClass = PoolClass::Relay;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    const SETUP_DEADLINE: nervix_interconnect::DuplexSetupDeadline =
        nervix_interconnect::DuplexSetupDeadline::ConnectionSetup;
}

/// What a serving node sends over its link, each naming the producer it concerns by its key.
#[derive(Debug, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) enum ClientProducerLinkItem {
    Open {
        key: u64,
        user: UserName,
        domain: DomainName,
        ingestor: IngestorName,
        expected_fields: Vec<SchemaField>,
        limits: ClientProducerLimits,
        max_batch_bytes: NonZeroU64,
    },
    Submit {
        key: u64,
        submission: NonZeroU64,
        batch: Vec<u8>,
    },
    /// The serving node counts the batch as possibly admitted from now on, and the owning node may
    /// admit it.
    Clear {
        key: u64,
        submission: NonZeroU64,
    },
    Close {
        key: u64,
    },
    Detach {
        key: u64,
    },
    Heartbeat,
}

impl ClientProducerLinkItem {
    /// What a `Submit` frame encodes besides the batch it forwards. rkyv writes the batch's bytes
    /// first and then the archived frame as its root at the root's alignment, so the archive root
    /// and that alignment bound everything else.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a Submit frame stores its batch and then its archive root at the root's \
                      alignment"
        )
    )]
    const SUBMIT_ENVELOPE_BYTES: usize = size_of::<ArchivedClientProducerLinkItem>()
        + align_of::<ArchivedClientProducerLinkItem>()
        - 1;

    /// The largest batch one `Submit` frame carries within a frame bound of `frame_bytes`, or
    /// `None` when the bound cannot hold the frame's envelope and a byte of batch beside it.
    fn largest_batch_within(frame_bytes: u64) -> Option<NonZeroU64> {
        let envelope: u64 = Self::SUBMIT_ENVELOPE_BYTES.arch_into();
        let batch = frame_bytes.checked_sub(envelope)?;
        NonZeroU64::new(batch)
    }
}

/// What an owning node answers over a link.
#[derive(Debug, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) enum ClientProducerLinkEvent {
    LinkOpened {
        heartbeat: AnnouncedLinkHeartbeat,
    },
    Opened {
        key: u64,
        description: ClientProducerDescription,
    },
    Refused {
        key: u64,
        refusal: ClientProducerRefusal,
    },
    /// The batch's turn in the ingestor's window has come, and the owning node admits it once the
    /// serving node cleared it.
    Admitting {
        key: u64,
        submission: NonZeroU64,
    },
    Outcome {
        key: u64,
        submission: NonZeroU64,
        outcome: ClientSubmissionOutcome,
        detail: Option<String>,
    },
    Admission {
        key: u64,
        admission: ClientProducerAdmission,
    },
    /// The owning node ended the producer; nothing about it follows.
    Ended {
        key: u64,
        reason: ClientProducerEndReason,
    },
    /// The producer was released after it closed or detached; nothing about it follows.
    Closed {
        key: u64,
    },
    Heartbeat,
}

/// The links this node keeps to the owning nodes of the producers it forwards. Cloning it shares
/// them.
#[derive(Clone)]
pub(super) struct ProducerLinks {
    inner: Arc<LinksInner>,
}

struct LinksInner {
    settings: ClientLinkCapabilities,
    interconnect: Transport,
    local_node: ClusterNodeName,
    /// The largest batch a `Submit` frame within this node's relay encoded limit carries, or
    /// `None` when that limit cannot carry one beside the frame's envelope.
    largest_batch: Option<NonZeroU64>,
    links: DashMap<ClusterNodeName, LinkHandle, RandomState>,
    /// The key the next forwarded producer takes. Keys are never reused within the process, so a
    /// late frame about a producer can never reach a later one.
    next_key: AtomicU64,
}

/// The commands of one serving link's task.
#[derive(Clone)]
struct LinkHandle {
    commands: mpsc::UnboundedSender<LinkCommand>,
}

impl LinkHandle {
    /// A handle and the commands its link's task serves.
    fn new() -> (Self, mpsc::UnboundedReceiver<LinkCommand>) {
        let (commands, receiver) = mpsc::unbounded_channel();
        (Self { commands }, receiver)
    }
}

enum LinkCommand {
    Open {
        key: u64,
        open: ProducerOpen,
        reply: oneshot::Sender<Result<OpenedRoute, ClientProducerRefusal>>,
    },
    Submit {
        key: u64,
        submission: NonZeroU64,
        batch: Bytes,
    },
    Close {
        key: u64,
    },
    Detach {
        key: u64,
    },
}

/// A producer attached through a link. Dropping it detaches the producer.
pub(in crate::application) struct ForwardedProducer {
    key: u64,
    commands: mpsc::UnboundedSender<LinkCommand>,
    detached: bool,
}

impl ForwardedProducer {
    /// Hands one batch to the link. A link that already ended takes nothing: the batch never
    /// reaches the owning node.
    pub(super) fn submit(
        &self,
        submission: ClientSubmissionId,
        batch: Bytes,
    ) -> Result<(), RouteEnded> {
        let command = LinkCommand::Submit {
            key: self.key,
            submission: submission.get(),
            batch,
        };
        self.commands.send(command).map_err(|_| RouteEnded)
    }

    pub(super) fn close(mut self) {
        self.detached = true;
        self.commands
            .send(LinkCommand::Close { key: self.key })
            .means_shutdown("client producer link");
    }
}

impl Drop for ForwardedProducer {
    fn drop(&mut self) {
        if self.detached {
            return;
        }
        self.commands
            .send(LinkCommand::Detach { key: self.key })
            .means_shutdown("client producer link");
    }
}

impl ProducerLinks {
    /// The links of a node whose relay pool encodes frames of at most `relay_encoded_bytes`.
    pub(super) fn new(
        interconnect: Transport,
        local_node: ClusterNodeName,
        settings: ClientLinkCapabilities,
        relay_encoded_bytes: u64,
    ) -> Self {
        Self {
            inner: Arc::new(LinksInner {
                settings,
                interconnect,
                local_node,
                largest_batch: ClientProducerLinkItem::largest_batch_within(relay_encoded_bytes),
                links: DashMap::with_hasher(RandomState::default()),
                next_key: AtomicU64::new(1),
            }),
        }
    }

    /// Attaches a producer to the client ingestor `owner` executes, over this node's link to it.
    /// The producer asks for no batch larger than a frame this node sends carries, and the owning
    /// node grants none larger than a frame it accepts carries.
    pub(super) async fn open(
        &self,
        owner: &ClusterNodeName,
        mut open: ProducerOpen,
    ) -> Result<OpenedRoute, ClientProducerRefusal> {
        let Some(largest_batch) = self.inner.largest_batch else {
            debug!(%owner, "this node's relay encoded limit cannot carry a forwarded batch");
            return Err(ClientProducerRefusal::NodeCapacityExhausted);
        };
        open.max_batch_bytes = open.max_batch_bytes.min(largest_batch);
        let key = self.inner.next_key.fetch_add(1, Ordering::Relaxed);
        let (reply, answer) = oneshot::channel();
        let mut command = LinkCommand::Open { key, open, reply };
        // A link found closed has ended since it was looked up; the command comes back, and a new
        // link takes it.
        for _ in 0..2 {
            let link = self.link_to(owner);
            match link.commands.send(command) {
                Ok(()) => {
                    return match nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        nervix_primitives::time::timeout(
                            self.inner.settings.producer_open_timeout(),
                            answer,
                        )
                    )
                    .await
                    {
                        Ok(Ok(opened)) => opened,
                        // The link ended before the owning node answered.
                        Ok(Err(_)) => Err(ClientProducerRefusal::EndpointUnavailable),
                        Err(_) => {
                            debug!(%owner, "a forwarded producer open outlived its deadline");
                            Err(ClientProducerRefusal::EndpointUnavailable)
                        }
                    };
                }
                Err(returned) => {
                    self.forget(owner, &link);
                    command = returned.0;
                }
            }
        }
        Err(ClientProducerRefusal::EndpointUnavailable)
    }

    /// The link to `owner`, opening one when there is none or the one there has ended. Two opens
    /// racing for one owner start one link, because the check and the replacement happen under
    /// the map's entry for that owner.
    fn link_to(&self, owner: &ClusterNodeName) -> LinkHandle {
        let mut started = None;
        let link = self
            .inner
            .links
            .entry(owner.clone())
            .and_modify(|current| {
                if current.commands.is_closed() {
                    let (link, commands) = LinkHandle::new();
                    *current = link;
                    started = Some(commands);
                }
            })
            .or_insert_with(|| {
                let (link, commands) = LinkHandle::new();
                started = Some(commands);
                link
            })
            .clone();
        if let Some(commands) = started {
            let serving = ServingLink {
                links: self.clone(),
                owner: owner.clone(),
                own: link.commands.clone(),
                pending: HashMap::default(),
                routes: HashMap::default(),
            };
            nervix_primitives::task::spawn(serving.run(commands));
        }
        link
    }

    /// Removes the link to `owner` if it is still `link`.
    fn forget(&self, owner: &ClusterNodeName, link: &LinkHandle) {
        self.inner
            .links
            .remove_if(owner, |_, current| {
                current.commands.same_channel(&link.commands)
            })
            .discarded("a link another open already replaced stays in place");
    }
}

/// A forwarded producer as the serving side of its link routes it.
struct ForwardedRoute {
    events: mpsc::UnboundedSender<ClientProducerEvent>,
    admission: watch::Sender<ClientProducerAdmission>,
    submissions: ForwardedSubmissions,
    /// The largest batch the owning node granted, which one frame within both nodes' relay bounds
    /// carries.
    largest_batch: NonZeroU64,
}

impl ForwardedRoute {
    /// Takes one batch for the link and returns the bytes its `Submit` frame carries, recording the
    /// batch as handed to the link. A batch above the grant stays on this node and is answered at
    /// once as not admitted, as the owning node answers a batch above a grant it receives: its frame
    /// could exceed a node's relay bound and end the link with every producer on it.
    fn take(&mut self, submission: NonZeroU64, batch: Bytes) -> Option<Vec<u8>> {
        let size: u64 = batch.len().arch_into();
        let limit = self.largest_batch.get();
        if size > limit {
            let refusal = ClientProducerEvent::Outcome {
                submission: ClientSubmissionId::new(submission),
                outcome: ClientSubmissionOutcome::NotAdmitted(
                    ClientSubmissionRefusal::InvalidBatch(ClientBatchDefect::TooLarge),
                ),
                detail: Some(format!(
                    "a batch of {size} bytes exceeds the {limit} byte limit"
                )),
            };
            self.events
                .send(refusal)
                .means_peer_left("forwarded producer");
            return None;
        }
        self.submissions.track(submission);
        Some(batch.to_vec())
    }

    /// Ends the producer as lost with its owning node. Every batch the owning node cannot have
    /// admitted, because this side never cleared it, is answered as not admitted before the end,
    /// which leaves the cleared ones for the producer's session to report as of unknown outcome.
    fn end_with_lost_owner(self) {
        for submission in self.submissions.uncleared() {
            let refusal = ClientProducerEvent::Outcome {
                submission: ClientSubmissionId::new(submission),
                outcome: ClientSubmissionOutcome::NotAdmitted(
                    ClientSubmissionRefusal::ProducerEnded,
                ),
                detail: Some(
                    "the node that executes the ingestor was lost before it admitted the batch"
                        .to_string(),
                ),
            };
            self.events
                .send(refusal)
                .means_peer_left("forwarded producer");
        }
        self.events
            .send(ClientProducerEvent::Ended(
                ClientProducerEndReason::OwnerLost,
            ))
            .means_peer_left("forwarded producer");
    }
}

/// Whether the owning node may have admitted a batch this side handed to the link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Clearance {
    /// Not cleared, so the owning node cannot have admitted it.
    Uncleared,
    /// Cleared on the owning node's request, so it may have been admitted.
    Cleared,
}

/// The batches of one forwarded producer that this side handed to the link and holds no outcome
/// for, in submission order, with the clearance of each.
#[derive(Debug, Default)]
struct ForwardedSubmissions {
    submissions: BTreeMap<NonZeroU64, Clearance>,
}

impl ForwardedSubmissions {
    /// Records a batch handed to the link, which the owning node may admit only once it is
    /// cleared.
    fn track(&mut self, submission: NonZeroU64) {
        self.submissions
            .insert(submission, Clearance::Uncleared)
            .discarded("a submission identity is handed to the link once");
    }

    /// Clears a batch the owning node asks to admit, and says whether it was cleared. A batch that
    /// already has its outcome is no longer the owning node's to admit, so it stays uncleared.
    fn clear(&mut self, submission: NonZeroU64) -> bool {
        let Some(clearance) = self.submissions.get_mut(&submission) else {
            return false;
        };
        *clearance = Clearance::Cleared;
        true
    }

    /// Forgets a batch whose outcome arrived.
    fn answered(&mut self, submission: NonZeroU64) {
        self.submissions.remove(&submission);
    }

    /// The batches the owning node cannot have admitted, in submission order.
    fn uncleared(&self) -> Vec<NonZeroU64> {
        let mut uncleared = Vec::new();
        for (submission, clearance) in &self.submissions {
            if let Clearance::Uncleared = clearance {
                uncleared.push(*submission);
            }
        }
        uncleared
    }
}

/// The task that owns one serving link.
struct ServingLink {
    links: ProducerLinks,
    owner: ClusterNodeName,
    /// This link's own command sender, which names it in the registry.
    own: mpsc::UnboundedSender<LinkCommand>,
    /// Opens the owning node has not answered yet.
    pending: HashMap<u64, oneshot::Sender<Result<OpenedRoute, ClientProducerRefusal>>>,
    routes: HashMap<u64, ForwardedRoute>,
}

impl ServingLink {
    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<LinkCommand>) {
        let deadline = Instant::now() + self.links.inner.settings.producer_open_timeout();
        let opened = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(
                deadline,
                self.links.inner.interconnect.open_duplex_stream(
                    &self.owner,
                    OpenClientProducerLink {
                        serving_node: self.links.inner.local_node.clone(),
                        heartbeat: self.links.inner.settings.announced_heartbeat(),
                    },
                ),
            )
        )
        .await;
        let (sender, mut receiver) = match opened {
            Ok(Ok(opened)) => opened,
            Ok(Err(error)) => {
                debug!(owner = %self.owner, error = %format_args!("{error:#}"), "a client producer link did not open");
                self.end(&mut commands);
                return;
            }
            Err(_) => {
                self.end(&mut commands);
                return;
            }
        };
        let peer_heartbeat = match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline, receiver.next())
        )
        .await
        {
            Ok(Ok(Some(ClientProducerLinkEvent::LinkOpened { heartbeat }))) => heartbeat,
            _ => {
                self.end(&mut commands);
                return;
            }
        };
        let (items, queued) = mpsc::unbounded_channel();
        let mut writer = nervix_primitives::task::spawn(write_link(
            sender,
            queued,
            self.links.inner.settings.heartbeat_interval(),
        ));
        let mut last_heard = Instant::now();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                event = receiver.next() => match event {
                    Ok(Some(ClientProducerLinkEvent::LinkOpened { .. })) => break,
                    Ok(Some(event)) => {
                        last_heard = Instant::now();
                        self.deliver(event, &items);
                    }
                    Ok(None) => {
                        debug!(owner = %self.owner, "the owning node closed a client producer link");
                        break;
                    }
                    Err(error) => {
                        debug!(owner = %self.owner, error = %format_args!("{error:#}"), "a client producer link failed");
                        break;
                    }
                },
                command = commands.recv() => {
                    let Some(command) = command else {
                        break;
                    };
                    self.command(command, &items);
                }
                () = nervix_primitives::declare_timer!(silence, "Ends the link when the owning node is silent", nervix_primitives::time::sleep_until(last_heard + peer_heartbeat.silence_limit())) => {
                    debug!(owner = %self.owner, "the owning node fell silent on a client producer link");
                    break;
                }
                _ = &mut writer => {
                    debug!(owner = %self.owner, "a client producer link stopped taking frames");
                    break;
                }
            }
        }
        writer.abort();
        self.end(&mut commands);
    }

    /// Ends the link: every open it has not answered is refused, and every producer it routes
    /// ends as lost with its owning node, after its batches the owning node cannot have admitted
    /// are answered as not admitted.
    fn end(mut self, commands: &mut mpsc::UnboundedReceiver<LinkCommand>) {
        self.links.forget(
            &self.owner,
            &LinkHandle {
                commands: self.own.clone(),
            },
        );
        commands.close();
        // Commands queued after the registry dropped this link: their opens are refused with the
        // rest, and their batches never left this node, so they were never cleared.
        while let Ok(command) = commands.try_recv() {
            match command {
                LinkCommand::Open { reply, .. } => {
                    reply
                        .send(Err(ClientProducerRefusal::EndpointUnavailable))
                        .means_peer_left("forwarded producer open");
                }
                LinkCommand::Submit {
                    key, submission, ..
                } => {
                    if let Some(route) = self.routes.get_mut(&key) {
                        route.submissions.track(submission);
                    }
                }
                LinkCommand::Close { .. } | LinkCommand::Detach { .. } => {}
            }
        }
        for (_, reply) in self.pending.drain() {
            reply
                .send(Err(ClientProducerRefusal::EndpointUnavailable))
                .means_peer_left("forwarded producer open");
        }
        for (_, route) in self.routes.drain() {
            route.end_with_lost_owner();
        }
    }

    fn command(
        &mut self,
        command: LinkCommand,
        items: &mpsc::UnboundedSender<ClientProducerLinkItem>,
    ) {
        let item = match command {
            LinkCommand::Open { key, open, reply } => {
                let ProducerOpen {
                    user,
                    domain,
                    ingestor,
                    expected_fields,
                    limits,
                    max_batch_bytes,
                } = open;
                self.pending.insert(key, reply);
                ClientProducerLinkItem::Open {
                    key,
                    user,
                    domain,
                    ingestor,
                    expected_fields,
                    limits,
                    max_batch_bytes,
                }
            }
            LinkCommand::Submit {
                key,
                submission,
                batch,
            } => {
                let Some(route) = self.routes.get_mut(&key) else {
                    // The producer ended; that end answers every batch it still had.
                    return;
                };
                let Some(batch) = route.take(submission, batch) else {
                    return;
                };
                ClientProducerLinkItem::Submit {
                    key,
                    submission,
                    batch,
                }
            }
            LinkCommand::Close { key } => {
                if !self.routes.contains_key(&key) {
                    return;
                }
                ClientProducerLinkItem::Close { key }
            }
            LinkCommand::Detach { key } => {
                self.routes.remove(&key);
                ClientProducerLinkItem::Detach { key }
            }
        };
        // A writer that stopped ends the link at the next turn of its loop.
        items
            .send(item)
            .means_shutdown("client producer link writer");
    }

    /// Routes one answer of the owning node to the producer it concerns, and clears a batch the
    /// owning node asks to admit. A frame about a producer this side already let go of is dropped:
    /// the owning node learns of that from the detach the release sent.
    fn deliver(
        &mut self,
        event: ClientProducerLinkEvent,
        items: &mpsc::UnboundedSender<ClientProducerLinkItem>,
    ) {
        match event {
            ClientProducerLinkEvent::LinkOpened { .. } => unreachable!(
                "the ordered link opening is consumed once before routing producer events"
            ),
            ClientProducerLinkEvent::Opened { key, description } => {
                let Some(reply) = self.pending.remove(&key) else {
                    return;
                };
                let largest_batch = description.grant.max_batch_bytes;
                let (events, outcomes) = mpsc::unbounded_channel();
                let (admission, admission_receiver) = watch::channel(description.admission);
                let forwarded = ForwardedProducer {
                    key,
                    commands: self.own.clone(),
                    detached: false,
                };
                let opened = OpenedRoute {
                    description,
                    route: ProducerRoute::Forwarded(forwarded),
                    events: ClientProducerEvents {
                        outcomes,
                        admission: admission_receiver,
                    },
                };
                // An opener that left before the answer drops the route with the answer, which
                // detaches the producer.
                if reply.send(Ok(opened)).is_err() {
                    return;
                }
                let route = ForwardedRoute {
                    events,
                    admission,
                    submissions: ForwardedSubmissions::default(),
                    largest_batch,
                };
                self.routes.insert(key, route);
            }
            ClientProducerLinkEvent::Refused { key, refusal } => {
                let Some(reply) = self.pending.remove(&key) else {
                    return;
                };
                reply
                    .send(Err(refusal))
                    .means_peer_left("forwarded producer open");
            }
            ClientProducerLinkEvent::Admitting { key, submission } => {
                let Some(route) = self.routes.get_mut(&key) else {
                    return;
                };
                // Recorded before the answer leaves, so from the moment the owning node may admit
                // the batch, a lost link reports it as possibly admitted.
                if !route.submissions.clear(submission) {
                    return;
                }
                items
                    .send(ClientProducerLinkItem::Clear { key, submission })
                    .means_shutdown("client producer link writer");
            }
            ClientProducerLinkEvent::Outcome {
                key,
                submission,
                outcome,
                detail,
            } => {
                let Some(route) = self.routes.get_mut(&key) else {
                    return;
                };
                route.submissions.answered(submission);
                let event = ClientProducerEvent::Outcome {
                    submission: ClientSubmissionId::new(submission),
                    outcome,
                    detail,
                };
                route
                    .events
                    .send(event)
                    .means_peer_left("forwarded producer");
            }
            ClientProducerLinkEvent::Admission { key, admission } => {
                if let Some(route) = self.routes.get(&key) {
                    route.admission.send_replace(admission);
                }
            }
            ClientProducerLinkEvent::Ended { key, reason } => {
                let Some(route) = self.routes.remove(&key) else {
                    return;
                };
                route
                    .events
                    .send(ClientProducerEvent::Ended(reason))
                    .means_peer_left("forwarded producer");
            }
            ClientProducerLinkEvent::Closed { key } => {
                // Dropping the route closes the producer's events behind its last outcome.
                self.routes.remove(&key);
            }
            ClientProducerLinkEvent::Heartbeat => {}
        }
    }
}

/// Sends a serving link's frames in order, with a heartbeat while it has nothing else to send.
async fn write_link(
    mut sender: DuplexSender<OpenClientProducerLink>,
    mut items: mpsc::UnboundedReceiver<ClientProducerLinkItem>,
    heartbeat_interval: Duration,
) {
    let mut heartbeat = nervix_primitives::declare_timer!(
        silence,
        "Serving node's idle heartbeat on a producer link",
        nervix_primitives::time::interval(heartbeat_interval)
    );
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        nervix_primitives::task::consume_budget().await;
        let item = nervix_primitives::select! {
            biased;
            item = items.recv() => match item {
                Some(item) => item,
                None => break,
            },
            _ = heartbeat.tick() => ClientProducerLinkItem::Heartbeat,
        };
        if let Err(error) = sender.send(item).await {
            debug!(error = %format_args!("{error:#}"), "a client producer link refused a frame");
            return;
        }
    }
    sender
        .finish()
        .discarded("a link whose stream already failed has nothing left to half-close");
}

/// Answers the links serving nodes open to attach producers to the client ingestors this node
/// executes.
pub(super) fn serve_owner_links(
    interconnect: &Transport,
    runtime: Runtime,
    settings: ClientLinkCapabilities,
) -> error_stack::Result<(), HandlerRegistrationError> {
    // Peers rely on this node's committed relay batch bound, so a producer forwarded here is
    // granted no batch larger than a `Submit` frame within it carries.
    let committed_bound = interconnect.local_receive_bounds().relay_batch_bytes.get();
    let largest_batch = ClientProducerLinkItem::largest_batch_within(committed_bound);
    interconnect.register_duplex_handler::<OpenClientProducerLink, _, _>(
        move |context, request, items| {
            let runtime = runtime.clone();
            async move {
                if context.peer_node_id() != &request.serving_node {
                    return Err(Report::new(StreamHandlerError::new(format!(
                        "node '{}' opened a client producer link for node '{}'",
                        context.peer_node_id(),
                        request.serving_node
                    ))));
                }
                let (answers, answered) = owner_answer_channel(settings);
                let link = OwnerLink {
                    settings,
                    peer_heartbeat: request.heartbeat,
                    runtime,
                    serving_node: request.serving_node,
                    answers,
                    producers: HashMap::default(),
                    largest_batch,
                };
                nervix_primitives::task::spawn(link.run(items));
                Ok(DuplexResponses::new(ReceiverStream::new(answered).map(Ok)))
            }
        },
    )
}

/// The first bounded answer establishes the owner's cadence before any producer or idle event.
fn owner_answer_channel(
    settings: ClientLinkCapabilities,
) -> (
    mpsc::Sender<ClientProducerLinkEvent>,
    mpsc::Receiver<ClientProducerLinkEvent>,
) {
    let (answers, answered) = mpsc::channel(
        usize::try_from(settings.producer_answer_capacity().get())
            .assured("the link capability validates native channel capacity"),
    );
    answers
        .try_send(ClientProducerLinkEvent::LinkOpened {
            heartbeat: settings.announced_heartbeat(),
        })
        .assured("the positive empty answer queue holds its one opening");
    (answers, answered)
}

/// The owning side of one link: the producers it attached for the serving node.
struct OwnerLink {
    settings: ClientLinkCapabilities,
    peer_heartbeat: AnnouncedLinkHeartbeat,
    runtime: Runtime,
    serving_node: ClusterNodeName,
    answers: mpsc::Sender<ClientProducerLinkEvent>,
    producers: HashMap<u64, ClientProducerHandle>,
    /// The largest batch a `Submit` frame within this node's committed relay batch bound carries,
    /// or `None` when that bound cannot carry one beside the frame's envelope.
    largest_batch: Option<NonZeroU64>,
}

impl OwnerLink {
    async fn run(mut self, mut items: DuplexItems<ClientProducerLinkItem>) {
        let mut heartbeat = nervix_primitives::declare_timer!(
            silence,
            "Owning node's heartbeat on a producer link",
            nervix_primitives::time::interval(self.settings.heartbeat_interval())
        );
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut last_heard = Instant::now();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                item = items.next() => match item {
                    Ok(Some(ChargedItem { item, charge })) => {
                        last_heard = Instant::now();
                        // The producer's own grant, reserved from this node's budget when it
                        // opened, bounds a batch it holds from here on.
                        drop(charge);
                        if !self.item(item).await {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        debug!(
                            serving_node = %self.serving_node,
                            error = %format_args!("{error:#}"),
                            "a client producer link failed"
                        );
                        break;
                    }
                },
                _ = heartbeat.tick() => {
                    // A full queue is traffic the serving node will hear; a heartbeat adds nothing.
                    if let Err(mpsc::error::TrySendError::Closed(_)) =
                        self.answers.try_send(ClientProducerLinkEvent::Heartbeat)
                    {
                        break;
                    }
                }
                () = nervix_primitives::declare_timer!(silence, "Ends the link when the serving node is silent", nervix_primitives::time::sleep_until(last_heard + self.peer_heartbeat.silence_limit())) => {
                    debug!(
                        serving_node = %self.serving_node,
                        "a serving node fell silent on a client producer link"
                    );
                    break;
                }
            }
        }
        // Dropping the handles detaches every producer of the link; admitted work continues.
        let detached = self.producers.len();
        if detached > 0 {
            debug!(
                serving_node = %self.serving_node,
                producers = detached,
                "a client producer link ended and detached its producers"
            );
        }
    }

    /// Serves one frame. `false` means the link can carry no more answers.
    async fn item(&mut self, item: ClientProducerLinkItem) -> bool {
        match item {
            ClientProducerLinkItem::Open {
                key,
                user,
                domain,
                ingestor,
                expected_fields,
                limits,
                max_batch_bytes,
            } => {
                let Some(largest_batch) = self.largest_batch else {
                    debug!(
                        serving_node = %self.serving_node,
                        "this node's relay batch bound cannot carry a forwarded batch"
                    );
                    return self
                        .answers
                        .send(ClientProducerLinkEvent::Refused {
                            key,
                            refusal: ClientProducerRefusal::NodeCapacityExhausted,
                        })
                        .await
                        .is_ok();
                };
                let (clearance_requests, clearances) = mpsc::unbounded_channel();
                let request = ClientProducerOpenRequest {
                    user,
                    domain,
                    ingestor,
                    expected_fields,
                    limits,
                    max_batch_bytes: max_batch_bytes.min(largest_batch),
                    retention: ClientProducerRetention::Forwarded { clearance_requests },
                };
                let opened = self.runtime.open_client_producer(request).await;
                let OpenedClientProducer {
                    description,
                    handle,
                    events,
                } = match opened {
                    Ok(opened) => opened,
                    Err(refusal) => {
                        return self
                            .answers
                            .send(ClientProducerLinkEvent::Refused { key, refusal })
                            .await
                            .is_ok();
                    }
                };
                let answered = self
                    .answers
                    .send(ClientProducerLinkEvent::Opened { key, description })
                    .await;
                if answered.is_err() {
                    return false;
                }
                nervix_primitives::task::spawn(forward_events(
                    key,
                    events,
                    clearances,
                    self.answers.clone(),
                ));
                self.producers.insert(key, handle);
            }
            ClientProducerLinkItem::Submit {
                key,
                submission,
                batch,
            } => {
                if let Some(handle) = self.producers.get(&key) {
                    handle.submit(ClientSubmissionId::new(submission), Bytes::from(batch));
                }
            }
            ClientProducerLinkItem::Clear { key, submission } => {
                if let Some(handle) = self.producers.get(&key) {
                    handle.clear(ClientSubmissionId::new(submission));
                }
            }
            ClientProducerLinkItem::Close { key } => {
                if let Some(handle) = self.producers.remove(&key) {
                    handle.close();
                }
            }
            ClientProducerLinkItem::Detach { key } => {
                self.producers.remove(&key);
            }
            ClientProducerLinkItem::Heartbeat => {}
        }
        true
    }
}

/// Carries one attached producer's events over its link, in the order its endpoint produced them,
/// together with the endpoint's requests to clear its batches for admission, until the producer
/// ends or is released.
async fn forward_events(
    key: u64,
    events: ClientProducerEvents,
    mut clearances: mpsc::UnboundedReceiver<ClientSubmissionId>,
    answers: mpsc::Sender<ClientProducerLinkEvent>,
) {
    let ClientProducerEvents {
        mut outcomes,
        mut admission,
    } = events;
    let mut admission_open = true;
    let mut clearances_open = true;
    loop {
        nervix_primitives::task::consume_budget().await;
        let answer = nervix_primitives::select! {
            biased;
            event = outcomes.recv() => match event {
                Some(ClientProducerEvent::Outcome {
                    submission,
                    outcome,
                    detail,
                }) => ClientProducerLinkEvent::Outcome {
                    key,
                    submission: submission.get(),
                    outcome,
                    detail,
                },
                Some(ClientProducerEvent::Ended(reason)) => {
                    answers
                        .send(ClientProducerLinkEvent::Ended { key, reason })
                        .await
                        .means_peer_left("client producer link");
                    return;
                }
                None => {
                    answers
                        .send(ClientProducerLinkEvent::Closed { key })
                        .await
                        .means_peer_left("client producer link");
                    return;
                }
            },
            request = clearances.recv(), if clearances_open => {
                let Some(submission) = request else {
                    clearances_open = false;
                    continue;
                };
                ClientProducerLinkEvent::Admitting {
                    key,
                    submission: submission.get(),
                }
            }
            changed = admission.changed(), if admission_open => {
                if changed.is_err() {
                    admission_open = false;
                    continue;
                }
                let state = *admission.borrow_and_update();
                ClientProducerLinkEvent::Admission { key, admission: state }
            }
        };
        if answers.send(answer).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
#[path = "link_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "link_properties.rs"]
mod properties;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the production opening answer queue")
)]
#[path = "link_shuttle_tests.rs"]
mod shuttle_tests;
