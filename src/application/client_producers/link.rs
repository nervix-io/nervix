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
//! as the owning node would, without sending it. Each node's startup preflight checked that both
//! of its bounds carry a batch beside the frame's envelope, so every link carries one.
//!
//! The owning node admits a forwarded batch only once the serving node cleared it: when the
//! batch's turn comes it sends `Admitting`, and the serving node records that the batch may now be
//! admitted before it answers `Clear`. A link neither end hears from within the silence limit is
//! treated as lost. The serving node then answers every batch it never cleared as not admitted,
//! since the owning node cannot have admitted it, and ends every producer of the link as
//! `OwnerLost`, which leaves only the cleared batches of unknown outcome; the owning node detaches
//! them, and admitted work continues in its graph.
//!
//! The owning node's share of each credit shows in its held memory, in the `ingest` line and the
//! total, from the moment it is reserved until the batch that used it has its outcome, or until the
//! producer is released with the credit unused.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use ahash::{HashMap, RandomState};
use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::Report;
use futures_util::StreamExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{DataKind, Executor, HeldLine, Reservation};
use nervix_interconnect::{
    ChargedItem, DuplexItems, DuplexResponses, DuplexSender, ForwardedProducerRows,
    ForwardedProducerRowsPart, HandlerRegistrationError, InterconnectDuplexRequest, PoolClass,
    RequestSubquota, StreamHandlerError, Transport,
};
use nervix_models::{
    AnnouncedLinkHeartbeat, ClientBatchDefect, ClientLinkCapabilities, ClientProducerAdmission,
    ClientProducerDescription, ClientProducerEndReason, ClientProducerLimits,
    ClientProducerRefusal, ClientSubmissionOutcome, ClientSubmissionRefusal, ClusterNodeName,
    DomainName, DomainNodeRef, DomainNodeUnitRef, HeldMemoryHolder, IngestorName, ModelKind,
    SchemaField, UserName,
};
use nervix_primitives::{
    collections::DashMap,
    stream::wrappers::ReceiverStream,
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicU64, Ordering},
        mpsc, oneshot, watch,
    },
    time::{Instant, MissedTickBehavior},
};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use tracing::debug;

use super::{OpenedRoute, ProducerOpen, ProducerOpenFailure, ProducerRoute, RouteEnded};
use crate::{
    application::{client_endpoint_availability::LinkSince, client_link_bounds::ClientLinkBounds},
    runtime::{
        ClientProducerEvent, ClientProducerEvents, ClientProducerHandle, ClientProducerOpenRequest,
        ClientProducerRetention, ClientSubmissionId, OpenedClientProducer, Runtime,
    },
};

/// Opens the link a serving node keeps to one owning node.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct OpenClientProducerLink {
    /// The node that opens the link, which the owning node checks against the peer it
    /// authenticated.
    serving_node: ClusterNodeName,
    heartbeat: AnnouncedLinkHeartbeat,
    receive_frame_bytes: NonZeroU64,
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
    /// Asks the owning node to hold `bytes` of its memory for the batch that will use `credit`.
    Credit {
        key: u64,
        credit: NonZeroU64,
        bytes: NonZeroU64,
    },
    Submit {
        key: u64,
        submission: NonZeroU64,
        /// The credit whose memory on the owning node the batch takes.
        credit: NonZeroU64,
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
    pub(super) fn largest_batch_within(frame_bytes: u64) -> Option<NonZeroU64> {
        let envelope: u64 = Self::SUBMIT_ENVELOPE_BYTES.arch_into();
        let batch = frame_bytes.checked_sub(envelope)?;
        NonZeroU64::new(batch)
    }

    /// The smallest frame bound that carries a batch: a `Submit` frame's envelope and one byte of
    /// batch beside it.
    pub(super) fn smallest_submit_frame() -> NonZeroU64 {
        let envelope: u64 = Self::SUBMIT_ENVELOPE_BYTES.arch_into();
        NonZeroU64::MIN
            .checked_add(envelope)
            .assured("a frame's envelope is the size of one archived frame, far below u64::MAX")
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
    /// The owning node holds the credit's bytes for the batch that will use it.
    CreditGranted {
        key: u64,
        credit: NonZeroU64,
    },
    /// The owning node holds nothing for the credit: it could not reserve the bytes, because it is
    /// stopping or the bytes exceed its Data.
    CreditNotGranted {
        key: u64,
        credit: NonZeroU64,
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
    Rows {
        key: u64,
        submission: NonZeroU64,
        part: ForwardedProducerRowsPart,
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

impl ClientProducerLinkEvent {
    /// The root holds a part's first row. Reserve its maximum alignment padding before placing
    /// any further archived rows in the frame.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a row result frame holds its first row in the aligned archive root"
        )
    )]
    const ROWS_ENVELOPE_BYTES: usize = size_of::<ArchivedClientProducerLinkEvent>()
        + align_of::<ArchivedClientProducerLinkEvent>()
        - 1;

    fn row_payload_bytes(frame_bytes: NonZeroU64) -> u64 {
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a frame without spare space holds only its inline first row",
            frame_bytes
                .get()
                .saturating_sub(Self::ROWS_ENVELOPE_BYTES.arch_into())
        )
    }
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
    /// The largest batch a `Submit` frame within this node's relay encoded limit carries.
    largest_batch: NonZeroU64,
    receive_frame_bytes: NonZeroU64,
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
    Credit {
        key: u64,
        credit: NonZeroU64,
        bytes: NonZeroU64,
        reply: oneshot::Sender<OwnerShare>,
    },
    Submit {
        key: u64,
        submission: NonZeroU64,
        credit: NonZeroU64,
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
    /// The node that executes the producer's ingestor.
    owner: ClusterNodeName,
    commands: mpsc::UnboundedSender<LinkCommand>,
    detached: bool,
}

impl ForwardedProducer {
    /// Hands one batch to the link under the credit the owning node holds its memory for. A link
    /// that already ended takes nothing: the batch never reaches the owning node.
    pub(super) fn submit(
        &self,
        submission: ClientSubmissionId,
        credit: NonZeroU64,
        batch: Bytes,
    ) -> Result<(), RouteEnded> {
        let command = LinkCommand::Submit {
            key: self.key,
            submission: submission.get(),
            credit,
            batch,
        };
        self.commands.send(command).map_err(|_| RouteEnded)
    }

    /// Asks for the owning node's share of the producer's credits.
    pub(super) fn shares(&self) -> OwnerShares {
        OwnerShares {
            owner: self.owner.clone(),
            key: self.key,
            commands: self.commands.clone(),
        }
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

/// What the owning node answered for its share of one credit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum OwnerShare {
    /// The owning node holds the credit's bytes until the batch that uses them is answered, or until
    /// the producer is released.
    Held,
    /// The owning node holds nothing for the credit, or the producer or the link ended first.
    NotHeld,
}

/// Asks the node that executes a forwarded producer's ingestor to hold its share of the producer's
/// credits. Cloning it asks over the same link.
#[derive(Clone)]
pub(in crate::application) struct OwnerShares {
    owner: ClusterNodeName,
    key: u64,
    commands: mpsc::UnboundedSender<LinkCommand>,
}

impl OwnerShares {
    /// The node that holds these shares.
    pub(in crate::application) fn owner(&self) -> &ClusterNodeName {
        &self.owner
    }

    /// Asks the owning node to hold `bytes` for the batch that will use `credit`, and waits for its
    /// answer, which may wait while that node's memory is short.
    pub(in crate::application) async fn hold(
        &self,
        credit: NonZeroU64,
        bytes: NonZeroU64,
    ) -> OwnerShare {
        let (reply, answer) = oneshot::channel();
        let command = LinkCommand::Credit {
            key: self.key,
            credit,
            bytes,
            reply,
        };
        if self.commands.send(command).is_err() {
            return OwnerShare::NotHeld;
        }
        match answer.await {
            Ok(share) => share,
            // The link dropped the request when the producer or the link ended.
            Err(_) => OwnerShare::NotHeld,
        }
    }
}

impl ProducerLinks {
    /// The links of a node whose `Submit` frames, within its relay encoded limit, carry batches of
    /// at most `largest_batch` bytes.
    pub(super) fn new(
        interconnect: Transport,
        local_node: ClusterNodeName,
        settings: ClientLinkCapabilities,
        largest_batch: NonZeroU64,
        receive_frame_bytes: NonZeroU64,
    ) -> Self {
        Self {
            inner: Arc::new(LinksInner {
                settings,
                interconnect,
                local_node,
                largest_batch,
                receive_frame_bytes,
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
    ) -> Result<OpenedRoute, ProducerOpenFailure> {
        open.max_batch_bytes = open.max_batch_bytes.min(self.inner.largest_batch);
        let key = self.inner.next_key.fetch_add(1, Ordering::Relaxed);
        let (reply, answer) = oneshot::channel();
        // The link is read before the open is sent, so a connection established after a failure
        // ends the wait of the refusal that failure causes.
        let link = LinkSince::subscribe(&self.inner.interconnect, owner, PoolClass::Relay);
        let mut command = LinkCommand::Open { key, open, reply };
        // A link found closed has ended since it was looked up; the command comes back, and a new
        // link takes it.
        for _ in 0..2 {
            let handle = self.link_to(owner);
            match handle.commands.send(command) {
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
                        Ok(Ok(opened)) => opened.map_err(ProducerOpenFailure::Refused),
                        // The link ended before the owning node answered.
                        Ok(Err(_)) => Err(ProducerOpenFailure::LinkEnded(link)),
                        Err(_) => {
                            debug!(%owner, "a forwarded producer open outlived its deadline");
                            Err(ProducerOpenFailure::Unanswered)
                        }
                    };
                }
                Err(returned) => {
                    self.forget(owner, &handle);
                    command = returned.0;
                }
            }
        }
        Err(ProducerOpenFailure::LinkEnded(link))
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
    /// The credits the owning node has not answered for yet. Dropping a reply answers it as not
    /// held, which is what an ended route gives every credit still waiting.
    shares: HashMap<NonZeroU64, oneshot::Sender<OwnerShare>>,
    /// The largest batch the owning node granted, which one frame within both nodes' relay bounds
    /// carries.
    largest_batch: NonZeroU64,
    max_rows: NonZeroU32,
    row_results: BTreeMap<NonZeroU64, ForwardedProducerRows>,
}

impl ForwardedRoute {
    fn receive_rows(&mut self, submission: NonZeroU64, part: ForwardedProducerRowsPart) -> bool {
        if self.submissions.submissions.get(&submission) != Some(&Clearance::Cleared) {
            return false;
        }
        let rows = match self.row_results.entry(submission) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                let Some(rows) = ForwardedProducerRows::start(part, self.max_rows) else {
                    return false;
                };
                entry.insert(rows)
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                let rows = entry.into_mut();
                if !rows.append(part) {
                    return false;
                }
                rows
            }
        };
        if !rows.is_complete() {
            return true;
        }
        let rows = self
            .row_results
            .remove(&submission)
            .and_then(ForwardedProducerRows::finish)
            .verified("the complete row results are held under their submission");
        self.submissions.answered(submission);
        self.events
            .send(ClientProducerEvent::Outcome {
                submission: ClientSubmissionId::new(submission),
                outcome: ClientSubmissionOutcome::Rows(Box::new(rows)),
                detail: None,
            })
            .means_peer_left("forwarded producer");
        true
    }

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
                        receive_frame_bytes: self.links.inner.receive_frame_bytes,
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
                        if !self.deliver(event, &items) {
                            debug!(owner = %self.owner, "a client producer link returned invalid row results");
                            break;
                        }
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
                // Dropping the answer tells the opener the link ended before the owning node
                // answered.
                LinkCommand::Open { reply, .. } => drop(reply),
                LinkCommand::Submit {
                    key, submission, ..
                } => {
                    if let Some(route) = self.routes.get_mut(&key) {
                        route.submissions.track(submission);
                    }
                }
                LinkCommand::Credit { reply, .. } => {
                    reply
                        .send(OwnerShare::NotHeld)
                        .means_peer_left("forwarded producer credit");
                }
                LinkCommand::Close { .. } | LinkCommand::Detach { .. } => {}
            }
        }
        // The opens the owning node did not answer learn that the link ended from their dropped
        // answers.
        drop(std::mem::take(&mut self.pending));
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
            LinkCommand::Credit {
                key,
                credit,
                bytes,
                reply,
            } => {
                let Some(route) = self.routes.get_mut(&key) else {
                    // The producer ended, and nothing is held for it.
                    reply
                        .send(OwnerShare::NotHeld)
                        .means_peer_left("forwarded producer credit");
                    return;
                };
                route
                    .shares
                    .insert(credit, reply)
                    .discarded("a credit identity is asked for once");
                ClientProducerLinkItem::Credit { key, credit, bytes }
            }
            LinkCommand::Submit {
                key,
                submission,
                credit,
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
                    credit,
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

    /// Answers the credit the owning node answered for. An answer about a producer this side let go
    /// of, or a credit nobody waits for any more, is dropped.
    fn answer_share(&mut self, key: u64, credit: NonZeroU64, share: OwnerShare) {
        let Some(route) = self.routes.get_mut(&key) else {
            return;
        };
        let Some(reply) = route.shares.remove(&credit) else {
            return;
        };
        reply
            .send(share)
            .means_peer_left("forwarded producer credit");
    }

    /// Routes one answer of the owning node to the producer it concerns, and clears a batch the
    /// owning node asks to admit. A frame about a producer this side already let go of is dropped:
    /// the owning node learns of that from the detach the release sent.
    fn deliver(
        &mut self,
        event: ClientProducerLinkEvent,
        items: &mpsc::UnboundedSender<ClientProducerLinkItem>,
    ) -> bool {
        match event {
            ClientProducerLinkEvent::LinkOpened { .. } => unreachable!(
                "the ordered link opening is consumed once before routing producer events"
            ),
            ClientProducerLinkEvent::Opened { key, description } => {
                let Some(reply) = self.pending.remove(&key) else {
                    return true;
                };
                let largest_batch = description.grant.max_batch_bytes;
                let max_rows = description.grant.max_batch_rows;
                let (events, outcomes) = mpsc::unbounded_channel();
                let (admission, admission_receiver) = watch::channel(description.admission);
                let forwarded = ForwardedProducer {
                    key,
                    owner: self.owner.clone(),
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
                    return true;
                }
                let route = ForwardedRoute {
                    events,
                    admission,
                    submissions: ForwardedSubmissions::default(),
                    shares: HashMap::default(),
                    largest_batch,
                    max_rows,
                    row_results: BTreeMap::new(),
                };
                self.routes.insert(key, route);
            }
            ClientProducerLinkEvent::Refused { key, refusal } => {
                let Some(reply) = self.pending.remove(&key) else {
                    return true;
                };
                reply
                    .send(Err(refusal))
                    .means_peer_left("forwarded producer open");
            }
            ClientProducerLinkEvent::CreditGranted { key, credit } => {
                self.answer_share(key, credit, OwnerShare::Held);
            }
            ClientProducerLinkEvent::CreditNotGranted { key, credit } => {
                self.answer_share(key, credit, OwnerShare::NotHeld);
            }
            ClientProducerLinkEvent::Admitting { key, submission } => {
                let Some(route) = self.routes.get_mut(&key) else {
                    return true;
                };
                // Recorded before the answer leaves, so from the moment the owning node may admit
                // the batch, a lost link reports it as possibly admitted.
                if !route.submissions.clear(submission) {
                    return true;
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
                    return true;
                };
                if matches!(outcome, ClientSubmissionOutcome::Rows(_))
                    || route.row_results.contains_key(&submission)
                {
                    return false;
                }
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
            ClientProducerLinkEvent::Rows {
                key,
                submission,
                part,
            } => {
                if let Some(route) = self.routes.get_mut(&key) {
                    return route.receive_rows(submission, part);
                }
            }
            ClientProducerLinkEvent::Admission { key, admission } => {
                if let Some(route) = self.routes.get(&key) {
                    route.admission.send_replace(admission);
                }
            }
            ClientProducerLinkEvent::Ended { key, reason } => {
                if self
                    .routes
                    .get(&key)
                    .is_some_and(|route| !route.row_results.is_empty())
                {
                    return false;
                }
                let Some(route) = self.routes.remove(&key) else {
                    return true;
                };
                route
                    .events
                    .send(ClientProducerEvent::Ended(reason))
                    .means_peer_left("forwarded producer");
            }
            ClientProducerLinkEvent::Closed { key } => {
                if self
                    .routes
                    .get(&key)
                    .is_some_and(|route| !route.row_results.is_empty())
                {
                    return false;
                }
                // Dropping the route closes the producer's events behind its last outcome.
                self.routes.remove(&key);
            }
            ClientProducerLinkEvent::Heartbeat => {}
        }
        true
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
/// executes. Peers rely on this node's committed relay batch bound, so a producer forwarded here is
/// granted no batch larger than `largest_batch`, what a `Submit` frame within it carries.
pub(super) fn serve_owner_links(
    interconnect: &Transport,
    runtime: Runtime,
    settings: ClientLinkCapabilities,
    bounds: ClientLinkBounds,
) -> error_stack::Result<(), HandlerRegistrationError> {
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
                let smallest_frame = ClientLinkBounds::smallest_bound().as_u64();
                let receive_bytes = request.receive_frame_bytes;
                if receive_bytes.get() < smallest_frame {
                    let peer = &request.serving_node;
                    return Err(Report::new(StreamHandlerError::new(format!(
                        "producer link from '{peer}' allows {receive_bytes} bytes, below \
                         {smallest_frame}"
                    ))));
                }
                let (answers, answered) = owner_answer_channel(settings);
                let (held, held_shares) = mpsc::unbounded_channel();
                let link = OwnerLink {
                    settings,
                    peer_heartbeat: request.heartbeat,
                    runtime,
                    serving_node: request.serving_node,
                    answers,
                    producers: HashMap::default(),
                    held,
                    largest_batch: bounds.largest_received_batch(),
                    row_payload_bytes: ClientProducerLinkEvent::row_payload_bytes(
                        bounds.sent_frame_bytes().min(request.receive_frame_bytes),
                    ),
                };
                nervix_primitives::task::spawn(link.run(items, held_shares));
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
    producers: HashMap<u64, OwnerProducer>,
    /// Where a credit's reservation, which runs on a task of its own so that a wait for memory
    /// never holds up the link's other frames, returns to the link.
    held: mpsc::UnboundedSender<HeldShare>,
    /// The largest batch a `Submit` frame within this node's committed relay batch bound carries.
    largest_batch: NonZeroU64,
    row_payload_bytes: u64,
}

/// One producer the owning side attached for the serving node, with the memory it holds for the
/// producer's credits until their batches take it.
struct OwnerProducer {
    handle: ClientProducerHandle,
    /// Reserves this node's share of each credit, which counts for the ingestor the producer feeds.
    executor: Executor,
    /// The ingestor's `ingest` line, which shows this node's share of each credit while it is held.
    ingest: HeldLine,
    /// The credits this node holds memory for that no batch has used yet.
    shares: HashMap<NonZeroU64, Reservation>,
    /// Hands a forwarded batch's share to the task that answers the batch, which releases the share
    /// with the batch's outcome.
    charges: mpsc::UnboundedSender<SubmittedShare>,
    /// Ends every reservation still waiting for one of the producer's credits once the producer is
    /// released.
    released: CancellationToken,
}

/// What a credit's reservation came to.
struct HeldShare {
    key: u64,
    credit: NonZeroU64,
    /// `None` when this node could not reserve the bytes: it is stopping, or they exceed its Data.
    reservation: Option<Reservation>,
}

/// The share one forwarded batch holds until its outcome.
struct SubmittedShare {
    submission: ClientSubmissionId,
    charge: Reservation,
}

/// What reserving this node's share of one credit needs, on a task of its own so that a wait for
/// memory never holds up the link's other frames.
struct ReservingShare {
    /// Reserves the share for the ingestor the producer feeds.
    executor: Executor,
    /// Shows the share in the ingestor's held memory while it is held.
    ingest: HeldLine,
    /// Ends the wait once the producer is released.
    released: CancellationToken,
    /// Where the share returns to the link.
    held: mpsc::UnboundedSender<HeldShare>,
}

impl ReservingShare {
    /// Reserves `bytes` for `credit` of the producer `key`, waiting for room in Data as new work
    /// from a source while holding nothing, and returns the share to the link. A producer released
    /// meanwhile gets nothing reserved and nothing returned.
    async fn hold(self, key: u64, credit: NonZeroU64, bytes: NonZeroU64) {
        let ReservingShare {
            executor,
            ingest,
            released,
            held,
        } = self;
        let reserved = nervix_primitives::select! {
            reserved = executor.reserve(DataKind::Source, bytes.get()) => reserved,
            () = released.cancelled() => return,
        };
        let reservation = match reserved {
            Ok(reservation) => Some(reservation.held_as(&ingest)),
            Err(error) => {
                debug!(
                    error = %format_args!("{error:#}"),
                    "a forwarded producer's credit could not be held on this node"
                );
                None
            }
        };
        held.send(HeldShare {
            key,
            credit,
            reservation,
        })
        .means_shutdown("client producer link");
    }
}

impl OwnerLink {
    async fn run(
        mut self,
        mut items: DuplexItems<ClientProducerLinkItem>,
        mut held_shares: mpsc::UnboundedReceiver<HeldShare>,
    ) {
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
                        // A batch is held from here on under the credit this node reserved for it
                        // before the serving node granted the client that credit.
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
                share = held_shares.recv() => {
                    let share = share.assured("the link holds the sender of its own reservations");
                    if !self.held(share).await {
                        break;
                    }
                }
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
        // Dropping the handles detaches every producer of the link; admitted work continues, and
        // every reservation still waiting for one of their credits stops.
        for producer in self.producers.values() {
            producer.released.cancel();
        }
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
                let (clearance_requests, clearances) = mpsc::unbounded_channel();
                // One credit carries one batch, and a credit larger than this node's Data, all
                // that new work from a source may take, could never be held here.
                let data = self
                    .runtime
                    .executor()
                    .data_limits()
                    .ceiling(DataKind::Source)
                    .assured("a source may take Data alone, which is a byte count");
                let max_batch_bytes = max_batch_bytes.min(self.largest_batch);
                let max_batch_bytes = NonZeroU64::new(max_batch_bytes.get().min(data))
                    .assured("both bounds are non-zero, and Data is never empty");
                let fed = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, &ingestor);
                let request = ClientProducerOpenRequest {
                    user,
                    domain,
                    ingestor,
                    expected_fields,
                    limits,
                    max_batch_bytes,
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
                let (charges, submitted) = mpsc::unbounded_channel();
                nervix_primitives::task::spawn(forward_events(
                    key,
                    events,
                    clearances,
                    submitted,
                    self.answers.clone(),
                    self.row_payload_bytes,
                ));
                let executor = self
                    .runtime
                    .executor_for_unit(&DomainNodeUnitRef::single(fed));
                let producer = OwnerProducer {
                    handle,
                    ingest: executor.held_memory().line(HeldMemoryHolder::Ingest),
                    executor,
                    shares: HashMap::default(),
                    charges,
                    released: CancellationToken::new(),
                };
                self.producers.insert(key, producer);
            }
            ClientProducerLinkItem::Credit { key, credit, bytes } => {
                self.reserve(key, credit, bytes)
            }
            ClientProducerLinkItem::Submit {
                key,
                submission,
                credit,
                batch,
            } => {
                let Some(producer) = self.producers.get_mut(&key) else {
                    return true;
                };
                // The serving node grants a credit only once this node answered that it holds
                // the bytes, and forwards no batch larger than its credit. Anything else breaks
                // the link's contract.
                let Some(charge) = producer.shares.remove(&credit) else {
                    debug!(
                        serving_node = %self.serving_node,
                        "a serving node forwarded a batch under a credit this node holds nothing for"
                    );
                    return false;
                };
                let size: u64 = batch.len().arch_into();
                if size > charge.bytes() {
                    debug!(
                        serving_node = %self.serving_node,
                        size,
                        credit = charge.bytes(),
                        "a serving node forwarded a batch larger than its credit"
                    );
                    return false;
                }
                let submission = ClientSubmissionId::new(submission);
                producer
                    .charges
                    .send(SubmittedShare { submission, charge })
                    .means_peer_left("forwarded producer events");
                producer.handle.submit(submission, Bytes::from(batch));
            }
            ClientProducerLinkItem::Clear { key, submission } => {
                if let Some(producer) = self.producers.get(&key) {
                    producer.handle.clear(ClientSubmissionId::new(submission));
                }
            }
            ClientProducerLinkItem::Close { key } => {
                if let Some(producer) = self.producers.remove(&key) {
                    producer.released.cancel();
                    producer.handle.close();
                }
            }
            ClientProducerLinkItem::Detach { key } => {
                if let Some(producer) = self.producers.remove(&key) {
                    producer.released.cancel();
                }
            }
            ClientProducerLinkItem::Heartbeat => {}
        }
        true
    }

    /// Reserves this node's share of one credit on a task of its own, waiting for room in Data, as
    /// new work from a source, while holding nothing, and returns it to the link. A producer this node no
    /// longer holds has nothing to reserve for.
    fn reserve(&self, key: u64, credit: NonZeroU64, bytes: NonZeroU64) {
        let Some(producer) = self.producers.get(&key) else {
            return;
        };
        let reserving = ReservingShare {
            executor: producer.executor.clone(),
            ingest: producer.ingest.clone(),
            released: producer.released.clone(),
            held: self.held.clone(),
        };
        nervix_primitives::task::spawn(reserving.hold(key, credit, bytes));
    }

    /// Keeps a reserved share and tells the serving node, or tells it that nothing is held. A share
    /// for a producer released meanwhile is dropped with its reservation. `false` means the link can
    /// carry no more answers.
    async fn held(&mut self, share: HeldShare) -> bool {
        let HeldShare {
            key,
            credit,
            reservation,
        } = share;
        let Some(producer) = self.producers.get_mut(&key) else {
            return true;
        };
        let answer = match reservation {
            Some(reservation) => {
                producer
                    .shares
                    .insert(credit, reservation)
                    .discarded("the serving node asks for each credit once");
                ClientProducerLinkEvent::CreditGranted { key, credit }
            }
            None => ClientProducerLinkEvent::CreditNotGranted { key, credit },
        };
        self.answers.send(answer).await.is_ok()
    }
}

/// Carries one attached producer's events over its link, in the order its endpoint produced them,
/// together with the endpoint's requests to clear its batches for admission, until the producer
/// ends or is released.
async fn forward_events(
    key: u64,
    events: ClientProducerEvents,
    mut clearances: mpsc::UnboundedReceiver<ClientSubmissionId>,
    mut submitted: mpsc::UnboundedReceiver<SubmittedShare>,
    answers: mpsc::Sender<ClientProducerLinkEvent>,
    row_payload_bytes: u64,
) {
    let ClientProducerEvents {
        mut outcomes,
        mut admission,
    } = events;
    let mut admission_open = true;
    let mut clearances_open = true;
    // The share each batch still waiting for its outcome holds. The link sends a batch's share
    // before it hands the batch to the endpoint, so the share is queued before the outcome can be.
    let mut charges: HashMap<ClientSubmissionId, Reservation> = HashMap::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        let answer = nervix_primitives::select! {
            biased;
            event = outcomes.recv() => match event {
                Some(ClientProducerEvent::Outcome {
                    submission,
                    outcome,
                    detail,
                }) => {
                    while let Ok(SubmittedShare { submission, charge }) = submitted.try_recv() {
                        charges
                            .insert(submission, charge)
                            .discarded("a submission identity is forwarded once");
                    }
                    // Released with the outcome, as the serving node releases its own share.
                    charges.remove(&submission);
                    if let ClientSubmissionOutcome::Rows(rows) = outcome {
                        for part in ForwardedProducerRowsPart::split(*rows, row_payload_bytes) {
                            nervix_primitives::task::consume_budget().await;
                            if answers.send(ClientProducerLinkEvent::Rows {
                                key,
                                submission: submission.get(),
                                part,
                            }).await.is_err() {
                                return;
                            }
                        }
                        continue;
                    }
                    ClientProducerLinkEvent::Outcome {
                        key,
                        submission: submission.get(),
                        outcome,
                        detail,
                    }
                }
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
