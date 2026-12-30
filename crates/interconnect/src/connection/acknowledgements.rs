//! The stream that carries this node's relay acknowledgements to one peer.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One ordered acknowledgement stream for each peer this node owes acknowledgements:
//!   opening it once there is something to send, taking each acknowledgement once it has written
//!   the one before it, writing each as one frame, keeping every frame the peer has not confirmed,
//!   completing each sender once its frame is confirmed, and sending the unconfirmed frames again,
//!   in order, on the next stream after one breaks. It also owns the receiving side: applying the
//!   frames in order and confirming each.
//! - **Depends on.** The authenticated management connection and its acknowledgement stream
//!   slots, the duplex framing, the incoming queue, the peer's relay owner, and the member link
//!   and retry pause every send towards another node follows.
//! - **Must not know.** What an acknowledgement resolves, or whether a peer lives: pings, health
//!   probes and membership alone decide that.
//!
//! An acknowledgement carries no data. It never waits behind a relay body, and no count of
//! requests holds it back: the stream's flow control does, while the peer's incoming queue has
//! no room for the next one. What the stream has no room for waits with whoever owes it, so a peer
//! that takes nothing, or cannot be reached, leaves the management class to the messages every
//! other peer waits for. A sender either waits until the peer confirms its acknowledgement, or
//! hands it over and waits for the confirmation later. A frame sent again after a break can reach
//! the peer twice; the peer applies each acknowledgement idempotently.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::VecDeque, future::poll_fn, pin::Pin};

use bytes::Bytes;
use error_stack::Report;
use h2::{RecvStream, server};
use http::{Response, StatusCode, Version};
use meticulous::OptionExt as _;
use nervix_execution::MemoryClass;
use nervix_models::{ClusterNodeName, RemoteAckOutcome, RemoteAckResolution};
use nervix_primitives::sync::{Arc, CancellationToken, StdArc, mpsc, oneshot};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use tracing::debug;

use super::{
    InboundPeer, MemberLink, PoolClass, RelayAdmissionKey, RelayAdmissionRecord, StreamLease,
    TransportState,
    duplex::{FrameReader, FrameWriter, OpenedDuplexStream, PreparedFrame},
    until_reset,
};
use crate::{
    Envelope, RequestSubquota, TransportError,
    retry::{NextSend, RetryBackoff, RetryEnd, wait_to_send_again},
    wire::{self, AcknowledgementReceipt},
};

/// The path of the acknowledgement stream on a management connection.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
pub(super) const ACKNOWLEDGEMENTS_PATH: &str = "/v1/acknowledgements";

/// The terminal outcome of a relay delivery the peer sent to this node. Once the peer confirms the
/// acknowledgement that carries it, this node forgets the delivery's admission.
pub(super) struct AdmissionOutcome {
    pub(super) key: RelayAdmissionKey,
    pub(super) outcome: RemoteAckOutcome,
}

impl AdmissionOutcome {
    /// The admission a terminal acknowledgement to `peer` completes, and `None` for a progress
    /// report, which completes nothing.
    pub(super) fn of(peer: &ClusterNodeName, ack: &RemoteAckResolution) -> Option<Self> {
        if ack.outcome.is_progress() {
            return None;
        }
        Some(Self {
            key: RelayAdmissionKey {
                peer_node_id: peer.clone(),
                registration: ack.registration.clone(),
            },
            outcome: ack.outcome.clone(),
        })
    }
}

/// How many acknowledgements wait in front of a peer's stream while it writes one: the next. The
/// others stay with whoever owes them, and take their turn in the order they asked for it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the stream writes one frame at a time, so the next one alone keeps it writing"
    )
)]
const NEXT_IN_LINE: usize = 1;

/// Most consecutive already-buffered acknowledgement frames applied before emitting one cumulative
/// [`AcknowledgementReceipt`]. When no further frame is already buffered in the stream reader, a
/// receipt is emitted immediately with zero extra wait.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds receipt coalescing under burst arrival while emitting immediately when \
                  no further frame is buffered"
    )
)]
const MAX_COALESCED_RECEIPTS: u64 = 64;

/// The acknowledgements this node owes one peer, handed to the task that carries them.
pub(super) struct AcknowledgementLane {
    owed: mpsc::Sender<OwedAcknowledgement>,
}

/// An acknowledgement its peer's stream carries, whose confirmation nobody has seen yet.
///
/// The stream carries it until the peer confirms it, also when this is dropped. It confirms
/// acknowledgements in the order it took them, so whoever handed over several learns that one was
/// confirmed no later than any handed over after it.
#[derive(Debug)]
#[must_use = "only the confirmation tells that the peer took the acknowledgement"]
pub struct AcknowledgementUnderWay {
    confirmed: oneshot::Receiver<Result<(), Report<TransportError>>>,
}

impl AcknowledgementUnderWay {
    /// Waits until the peer has applied the acknowledgement, or its delivery ended without that. A
    /// wait dropped before it ends loses nothing, and another one goes on from there. The one that
    /// ends takes the confirmation, so nothing is left to wait for after it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every record acknowledgement, progress report and admission outcome a relay \
                      delivery owes its sender awaits its confirmation here"
        )
    )]
    pub async fn confirmation(&mut self) -> Result<(), Report<TransportError>> {
        match (&mut self.confirmed).await {
            Ok(confirmed) => confirmed,
            // The lane's task ends only when this node's transport stops.
            Err(_) => Err(Report::new(TransportError::ShuttingDown)),
        }
    }
}

/// One acknowledgement this node owes a peer.
struct OwedAcknowledgement {
    /// The encoded acknowledgement, length-prefixed once while uniquely owned and charged to the
    /// management class until the peer confirms it.
    frame: PreparedFrame,
    admission: Option<AdmissionOutcome>,
    confirmed: oneshot::Sender<Result<(), Report<TransportError>>>,
}

impl AcknowledgementLane {
    /// Starts the task that carries `peer`'s acknowledgements.
    pub(super) fn start(state: &TransportState, peer: ClusterNodeName) -> Self {
        let (owed, receiver) = mpsc::channel(NEXT_IN_LINE);
        let lane = LaneTask {
            state: state.clone(),
            peer,
            owed: receiver,
            unconfirmed: VecDeque::new(),
        };
        #[cfg_attr(
            nervix_lint,
            nervix::context(
                lifecycle,
                reason = "only the first acknowledgement owed to a peer starts that peer's lane, \
                          which then follows the peer's link and serves every acknowledgement for \
                          as long as the transport lives"
            )
        )]
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::lifecycle_call,
                reason = "starting this lane is a first-use installation: the target's once-cell \
                          has one winner and is never reset"
            )
        )]
        let worker = async move {
            lane.run().await;
        };
        state.tasks.spawn(worker);
        Self { owed }
    }

    /// Hands `frame`, one encoded acknowledgement, to the stream, once the stream has taken what was
    /// handed over before. From then on the lane delivers it even when this caller stops waiting.
    async fn hand_over(
        &self,
        frame: PreparedFrame,
        admission: Option<AdmissionOutcome>,
    ) -> Result<AcknowledgementUnderWay, Report<TransportError>> {
        let (completion, confirmed) = oneshot::channel();
        // The lane's task ends only when this node's transport stops.
        self.owed
            .send(OwedAcknowledgement {
                frame,
                admission,
                confirmed: completion,
            })
            .await
            .map_err(|_| Report::new(TransportError::ShuttingDown))?;
        Ok(AcknowledgementUnderWay { confirmed })
    }
}

/// An acknowledgement written to the current stream or waiting for the next one.
struct UnconfirmedAcknowledgement {
    owed: OwedAcknowledgement,
    /// The admission record this acknowledgement completes, found when it was first written.
    record: Option<StdArc<RelayAdmissionRecord>>,
}

impl UnconfirmedAcknowledgement {
    fn confirm(self, state: &TransportState) {
        if let Some(record) = &self.record {
            state.retire_relay_record(record, record.status());
        }
        self.owed
            .confirmed
            .send(Ok(()))
            .means_peer_left("the sender of an acknowledgement its peer applied");
    }

    fn fail(self, error: Report<TransportError>) {
        self.owed
            .confirmed
            .send(Err(error))
            .means_peer_left("the sender of an acknowledgement that was not delivered");
    }
}

/// The task that owns one peer's acknowledgement stream and everything not yet confirmed on it.
struct LaneTask {
    state: TransportState,
    peer: ClusterNodeName,
    owed: mpsc::Receiver<OwedAcknowledgement>,
    /// Oldest first. The first `written` of them are on the current stream.
    unconfirmed: VecDeque<UnconfirmedAcknowledgement>,
}

/// One open acknowledgement stream: the lease that holds its slot, its two directions, and the
/// peer's relay owner the connection retained.
struct OpenStream {
    lease: StreamLease,
    writer: FrameWriter,
    reader: FrameReader,
}

/// What one attempt to open an acknowledgement stream produced.
enum OpenOutcome {
    /// The stream is open and carried its first unconfirmed acknowledgement.
    Opened(Box<OpenStream>),
    /// The leased connection began draining before the stream finished opening; try the next one.
    Drained,
}

/// Why an attempt to open a stream came to nothing.
enum OpenFailure {
    /// What ends the delivery happened while the stream opened.
    Ended(RetryEnd),
    /// The attempt failed.
    Failed(Report<TransportError>),
}

/// Why a stream stopped carrying acknowledgements.
enum StreamEnd {
    /// The stream or its connection failed: open another one. `progressed` tells whether the peer
    /// confirmed anything on it.
    Broken {
        error: Report<TransportError>,
        progressed: bool,
    },
    /// The connection began draining or its bound relay owner ended: the lease was released
    /// cleanly, and any unconfirmed acknowledgements go again in order on the replacement
    /// connection.
    Drained { progressed: bool },
    /// Nothing more can be sent: every sender is gone, or the transport stopped.
    Closed,
}

type WriteFuture = Pin<
    Box<dyn Future<Output = (FrameWriter, Result<(), Report<TransportError>>)> + Send + 'static>,
>;
type ReadFuture = Pin<
    Box<
        dyn Future<Output = (FrameReader, Result<Option<Vec<u8>>, Report<TransportError>>)>
            + Send
            + 'static,
    >,
>;

impl LaneTask {
    async fn run(mut self) {
        // The lane's own handle of the transport, so the options it reads stay borrowed from it
        // while the lane changes what it owes.
        let state = self.state.clone();
        let options = state.options();
        let mut backoff = RetryBackoff::new(options);
        // The lane follows its peer's link for as long as it lives: a stream is long-lived, so this
        // one subscription serves every stream it opens.
        let mut link = self.state.subscribe_link(&self.peer);
        // The failure the next attempt waits out first, with the link it found.
        let mut failed: Option<(MemberLink, Report<TransportError>)> = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.unconfirmed.is_empty() {
                let shutdown = self.state.shutdown_token();
                let owed = nervix_primitives::select! {
                    biased;
                    () = shutdown.cancelled() => None,
                    owed = self.owed.recv() => owed,
                };
                let Some(owed) = owed else {
                    return;
                };
                self.unconfirmed
                    .push_back(UnconfirmedAcknowledgement { owed, record: None });
            }
            if let Some((sent, error)) = failed.take() {
                // A stream that failed to open, or broke, opens again as every send towards another
                // node is sent again: at once when a connection came since, and otherwise after the
                // retry pause while the link stays.
                let next = wait_to_send_again(
                    &mut link,
                    &sent,
                    PoolClass::Management,
                    // The stream travels in a class the transport connects ahead of any request.
                    || {},
                    &mut backoff,
                    options,
                    self.ended(),
                )
                .await;
                if let NextSend::Ended(end) = next {
                    if self.end_delivery(end, Some(error)) {
                        return;
                    }
                    continue;
                }
            }
            let sent = *link.borrow_and_update();
            let opened = nervix_primitives::select! {
                biased;
                end = self.ended() => Err(OpenFailure::Ended(end)),
                opened = self.try_open() => opened.map_err(OpenFailure::Failed),
            };
            let stream = match opened {
                Ok(OpenOutcome::Opened(stream)) => *stream,
                Ok(OpenOutcome::Drained) => continue,
                Err(OpenFailure::Ended(end)) => {
                    if self.end_delivery(end, None) {
                        return;
                    }
                    continue;
                }
                Err(OpenFailure::Failed(error)) => {
                    if let Some(end) = RetryEnd::after(&error) {
                        if self.end_delivery(end, Some(error)) {
                            return;
                        }
                        continue;
                    }
                    debug!(
                        peer = %self.peer,
                        error = %format_args!("{error:#}"),
                        "an acknowledgement stream that failed to open is opened again"
                    );
                    failed = Some((sent, error));
                    continue;
                }
            };
            match self.drive(stream).await {
                StreamEnd::Broken { error, progressed } => {
                    debug!(
                        peer = %self.peer,
                        unconfirmed = self.unconfirmed.len(),
                        error = %format_args!("{error:#}"),
                        "an acknowledgement stream broke; its unconfirmed acknowledgements go again \
                         on the next one"
                    );
                    if progressed {
                        backoff.reset();
                    }
                    failed = Some((sent, error));
                }
                StreamEnd::Drained { progressed } => {
                    debug!(
                        peer = %self.peer,
                        unconfirmed = self.unconfirmed.len(),
                        "an acknowledgement stream closed as its management connection drained"
                    );
                    if progressed {
                        backoff.reset();
                    }
                }
                StreamEnd::Closed => {
                    self.end_delivery(RetryEnd::TransportStopped, None);
                    return;
                }
            }
        }
    }

    /// Fails every acknowledgement not yet confirmed, because `end` ended its delivery, the oldest
    /// with `cause`, the failure the delivery ended on, when one did. Returns whether the lane
    /// ends with it: only this node's transport stopping ends it, and a lane whose peer left
    /// carries what is owed to it next.
    fn end_delivery(&mut self, end: RetryEnd, mut cause: Option<Report<TransportError>>) -> bool {
        for unconfirmed in self.unconfirmed.drain(..) {
            let context = TransportError::Undeliverable {
                peer: self.peer.clone(),
                end,
            };
            let error = match cause.take() {
                Some(cause) => cause.change_context(context),
                None => Report::new(context),
            };
            unconfirmed.fail(error);
        }
        end == RetryEnd::TransportStopped
    }

    /// Resolves with what ends the delivery of the acknowledgements owed: this node's transport
    /// stopping, or membership no longer listing the peer.
    async fn ended(&self) -> RetryEnd {
        let shutdown = self.state.shutdown_token();
        nervix_primitives::select! {
            biased;
            () = shutdown.cancelled() => RetryEnd::TransportStopped,
            () = self.state.requests().target_left(&self.peer) => RetryEnd::MemberLeft,
        }
    }

    async fn try_open(&self) -> Result<OpenOutcome, Report<TransportError>> {
        let first = self
            .unconfirmed
            .front()
            .verified("a stream opens only for an acknowledgement that waits for it");
        let class = PoolClass::Management;
        // The stream waits for its slot and its peer for as long as its connection lives.
        let lease = self
            .state
            .lease(&self.peer, class, RequestSubquota::Acknowledgements, None)
            .await?;
        let draining = lease.connection.draining.clone();
        let opening = async {
            #[cfg(feature = "testing")]
            self.state
                .break_armed_link_for_test(&self.peer, super::ACKNOWLEDGEMENT_LINK_BREAK, &lease)
                .await;
            let OpenedDuplexStream { writer, body } = lease
                .connection
                .open_duplex_prepared(
                    &self.state,
                    ACKNOWLEDGEMENTS_PATH,
                    class,
                    first.owed.frame.clone(),
                    false,
                    None,
                )
                .await?;
            let reader = FrameReader::open(
                &self.state.executor,
                class.charge(),
                class.control_body_limit(&self.state.executor),
                body,
            )
            .await?;
            Ok::<_, Report<TransportError>>((writer, reader))
        };
        let opened = nervix_primitives::select! {
            biased;
            () = draining.cancelled() => return Ok(OpenOutcome::Drained),
            opened = opening => opened?,
        };
        let (writer, reader) = opened;
        Ok(OpenOutcome::Opened(Box::new(OpenStream {
            lease,
            writer,
            reader,
        })))
    }

    /// Carries acknowledgements on `stream` until it breaks or nothing more can be sent. Its first
    /// frame, the oldest unconfirmed acknowledgement, went with its opening.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every acknowledgement owed to one peer crosses this stream as a frame"
        )
    )]
    async fn drive(&mut self, stream: OpenStream) -> StreamEnd {
        let OpenStream {
            lease,
            writer,
            reader,
        } = stream;
        let mut written = 1_usize;
        self.find_admission_record(&lease, 0);
        // A write in progress and the read of the next receipt each keep their future across turns
        // of the loop, so neither is ever dropped part-way through a frame.
        let mut idle_writer = Some(writer);
        let mut writing: Option<WriteFuture> = None;
        let mut reading: ReadFuture = Box::pin(read_receipt(reader));
        let mut confirmed_here = 0_u64;
        let mut owed_open = true;
        let draining = lease.connection.draining.clone();
        let owner_closed = lease
            .connection
            .relay_owner
            .as_ref()
            .map(|owner| owner.closed.clone());
        loop {
            nervix_primitives::task::consume_budget().await;
            if writing.is_none()
                && written < self.unconfirmed.len()
                && let Some(writer) = idle_writer.take()
            {
                #[cfg(feature = "testing")]
                self.state
                    .break_armed_link_for_test(
                        &self.peer,
                        super::ACKNOWLEDGEMENT_LINK_BREAK,
                        &lease,
                    )
                    .await;
                self.find_admission_record(&lease, written);
                let frame = self
                    .unconfirmed
                    .get(written)
                    .verified("the check above found an acknowledgement not yet written")
                    .owed
                    .frame
                    .clone();
                writing = Some(Box::pin(write_frame(writer, frame)));
                written = written
                    .checked_add(1)
                    .assured("no more acknowledgements are written than are unconfirmed");
            }
            let write = async {
                match writing.as_mut() {
                    Some(write) => write.await,
                    None => std::future::pending().await,
                }
            };
            let all_written = written == self.unconfirmed.len();
            let owed = async {
                // The next acknowledgement is taken once every one before it is on the stream, so
                // the stream's flow control holds back whoever owes more.
                if owed_open && all_written {
                    self.owed.recv().await
                } else {
                    std::future::pending().await
                }
            };
            let shutdown = self.state.shutdown_token();
            let turn = nervix_primitives::select! {
                biased;
                () = shutdown.cancelled() => Turn::Stopped,
                () = draining.cancelled() => Turn::Drained,
                () = wait_optional_cancellation(owner_closed.as_ref()) => Turn::OwnerClosed,
                (reader, receipt) = &mut reading => Turn::Receipt(reader, receipt),
                (writer, result) = write => Turn::Written(writer, result),
                owed = owed => Turn::Owed(owed),
            };
            match turn {
                Turn::Stopped => return StreamEnd::Closed,
                Turn::Drained => {
                    finish_idle_writer(idle_writer.take());
                    return StreamEnd::Drained {
                        progressed: confirmed_here > 0,
                    };
                }
                Turn::OwnerClosed => {
                    // The peer left live membership (possibly kept for health probes): mark the
                    // connection for rebind once the peer returns and release this stream now so
                    // later admissions cannot run against the retired relay owner or stall drain.
                    lease.connection.relay_rebind.cancel();
                    finish_idle_writer(idle_writer.take());
                    return StreamEnd::Drained {
                        progressed: confirmed_here > 0,
                    };
                }
                Turn::Receipt(reader, receipt) => {
                    let confirmed = match receipt {
                        Ok(Some(frame)) => self.apply_receipt(frame, confirmed_here, written).await,
                        Ok(None) => Err(Report::new(TransportError::Decode(
                            "the peer ended an acknowledgement stream".to_string(),
                        ))),
                        Err(error) => Err(error),
                    };
                    let (applied, newly) = match confirmed {
                        Ok(confirmed) => confirmed,
                        Err(error) => {
                            return StreamEnd::Broken {
                                error,
                                progressed: confirmed_here > 0,
                            };
                        }
                    };
                    written = written
                        .checked_sub(newly)
                        .verified("a receipt confirms no more frames than this stream carried");
                    confirmed_here = applied;
                    reading = Box::pin(read_receipt(reader));
                }
                Turn::Written(writer, result) => {
                    writing = None;
                    if let Err(error) = result {
                        return StreamEnd::Broken {
                            error,
                            progressed: confirmed_here > 0,
                        };
                    }
                    idle_writer = Some(writer);
                }
                Turn::Owed(Some(owed)) => {
                    self.unconfirmed
                        .push_back(UnconfirmedAcknowledgement { owed, record: None });
                }
                Turn::Owed(None) => {
                    // Every sender is gone, with the target that held them. What is unconfirmed is
                    // still carried; once nothing is, the stream closes.
                    owed_open = false;
                    if self.unconfirmed.is_empty() {
                        return StreamEnd::Closed;
                    }
                }
            }
            if !owed_open && self.unconfirmed.is_empty() {
                return StreamEnd::Closed;
            }
        }
    }

    /// Finds the admission record the acknowledgement at `index` completes, the first time it is
    /// written, through the peer owner the stream's connection retained.
    fn find_admission_record(&mut self, lease: &StreamLease, index: usize) {
        let Some(unconfirmed) = self.unconfirmed.get_mut(index) else {
            return;
        };
        if unconfirmed.record.is_some() {
            return;
        }
        let Some(admission) = &unconfirmed.owed.admission else {
            return;
        };
        let Some(owner) = lease.connection.relay_owner.as_ref() else {
            return;
        };
        unconfirmed.record = owner.completed_admission(&admission.key, &admission.outcome);
    }

    /// Confirms what a receipt the peer sent on this stream newly applied, given that
    /// `confirmed_here` of its frames were confirmed before and `written` are on it unconfirmed.
    /// Returns the frames the stream has confirmed so far and how many of them are new.
    async fn apply_receipt(
        &mut self,
        frame: Vec<u8>,
        confirmed_here: u64,
        written: usize,
    ) -> Result<(u64, usize), Report<TransportError>> {
        let decoded = wire::decode_rkyv_payload::<AcknowledgementReceipt>(
            &self.state.executor,
            MemoryClass::Management.into(),
            frame,
        )
        .await?;
        let (receipt, _reservation) = decoded.into_parts();
        let Some(newly) = receipt.applied.checked_sub(confirmed_here) else {
            return Err(Report::new(TransportError::Decode(
                "an acknowledgement receipt went backwards".to_string(),
            )));
        };
        let newly = match usize::try_from(newly) {
            Ok(newly) if newly <= written => newly,
            Ok(_) | Err(_) => {
                return Err(Report::new(TransportError::Decode(
                    "an acknowledgement receipt confirmed frames never sent".to_string(),
                )));
            }
        };
        for _ in 0..newly {
            let confirmed = self
                .unconfirmed
                .pop_front()
                .verified("the check above bounds the receipt by the frames written here");
            confirmed.confirm(&self.state);
        }
        Ok((receipt.applied, newly))
    }
}

/// What one turn of a stream's loop came to.
enum Turn {
    Stopped,
    Drained,
    OwnerClosed,
    Receipt(FrameReader, Result<Option<Vec<u8>>, Report<TransportError>>),
    Written(FrameWriter, Result<(), Report<TransportError>>),
    Owed(Option<OwedAcknowledgement>),
}

async fn wait_optional_cancellation(token: Option<&CancellationToken>) {
    match token {
        Some(token) => token.cancelled().await,
        None => std::future::pending().await,
    }
}

fn finish_idle_writer(writer: Option<FrameWriter>) {
    if let Some(mut writer) = writer {
        writer.finish().discarded(
            "the connection is draining or rebinding, so dropping the stream ends it if \
             half-close fails",
        );
    }
}

async fn write_frame(
    mut writer: FrameWriter,
    frame: PreparedFrame,
) -> (FrameWriter, Result<(), Report<TransportError>>) {
    let result = writer.send_prepared(frame, false).await;
    (writer, result)
}

async fn read_receipt(
    mut reader: FrameReader,
) -> (FrameReader, Result<Option<Vec<u8>>, Report<TransportError>>) {
    let receipt = reader.next_frame().await;
    (reader, receipt)
}

impl TransportState {
    /// Sends `ack` to `peer` on the peer's acknowledgement stream and waits until the peer has
    /// applied it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every admission outcome a relay delivery owes its sender passes here"
        )
    )]
    pub(super) async fn send_acknowledgement(
        &self,
        peer: &ClusterNodeName,
        ack: RemoteAckResolution,
    ) -> Result<(), Report<TransportError>> {
        let mut under_way = self.hand_over_acknowledgement(peer, ack).await?;
        under_way.confirmation().await
    }

    /// Hands `ack` to `peer`'s acknowledgement stream, once the stream has taken what was handed
    /// over before, without waiting until the peer has applied it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every record acknowledgement, progress report and admission outcome a relay \
                      delivery owes its sender passes here"
        )
    )]
    pub(crate) async fn hand_over_acknowledgement(
        &self,
        peer: &ClusterNodeName,
        ack: RemoteAckResolution,
    ) -> Result<AcknowledgementUnderWay, Report<TransportError>> {
        let class = PoolClass::Management;
        let admission = AdmissionOutcome::of(peer, &ack);
        // An acknowledgement carries the outcome of a delivery this node already resolved, which
        // nothing presents again if it is lost. A full class therefore holds the encoding back.
        let frame = wire::encode_rkyv(
            &self.executor,
            class.charge(),
            class.control_body_limit(&self.executor),
            ack,
        )
        .await?;
        let frame = FrameWriter::prepare_frame(frame)?;
        let lane = self.acknowledgement_lane(peer).await?;
        lane.hand_over(frame, admission).await
    }

    /// The acknowledgement lane of `peer`'s target, started the first time it is needed. A peer
    /// with no target yet is waited for, as a stream lease waits for it.
    async fn acknowledgement_lane(
        &self,
        peer: &ClusterNodeName,
    ) -> Result<Arc<AcknowledgementLane>, Report<TransportError>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.admission_closed.is_cancelled() {
                return Err(Report::new(TransportError::ShuttingDown));
            }
            let changed = self.connection_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let pool = self
                .targets
                .load()
                .get(peer)
                .map(|target| Arc::clone(&target.pool));
            if let Some(pool) = pool {
                let lane = pool
                    .acknowledgements
                    .get_or_init(|| async {
                        Arc::new(AcknowledgementLane::start(self, peer.clone()))
                    })
                    .await;
                return Ok(Arc::clone(lane));
            }
            nervix_primitives::select! {
                () = self.admission_closed.cancelled() => {
                    return Err(Report::new(TransportError::ShuttingDown));
                }
                () = &mut changed => {}
            }
        }
    }

    /// Applies the acknowledgements a peer sends on one stream, in order, and confirms each once
    /// the incoming queue took it. Waiting for room in that queue stops reading the stream, so its
    /// flow control holds the peer back; the peer's reset ends the wait.
    pub(super) async fn serve_acknowledgements(
        &self,
        peer: InboundPeer,
        body: RecvStream,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        let class = PoolClass::Management;
        let frame_limit = class.control_body_limit(&self.executor);
        let Some(mut reader) = until_reset(
            &mut respond,
            FrameReader::open(&self.executor, class.charge(), frame_limit, body),
        )
        .await?
        else {
            return Ok(());
        };
        let headers = Response::builder()
            .status(StatusCode::OK)
            .version(Version::HTTP_2)
            .body(())
            .map_err(|error| {
                TransportError::with_cause(Report::new(error), TransportError::Http)
            })?;
        let mut writer = FrameWriter::new(
            respond
                .send_response(headers, false)
                .map_err(TransportError::from)?,
        );
        let mut applied = 0_u64;
        let mut unconfirmed_receipts = 0_u64;
        loop {
            nervix_primitives::task::consume_budget().await;
            let received = async {
                let Some(frame) = reader.next_frame().await? else {
                    return Ok(None);
                };
                let decoded = wire::decode_rkyv_payload::<RemoteAckResolution>(
                    &self.executor,
                    class.charge(),
                    frame,
                )
                .await?;
                let (ack, reservation) = decoded.into_parts();
                let admission = AdmissionOutcome::of(&peer.node_id, &ack);
                self.deliver_incoming(
                    peer.addr,
                    peer.node_id.clone(),
                    Envelope::Ack(ack),
                    Some(reservation),
                )
                .await?;
                Ok::<_, Report<TransportError>>(Some(admission))
            };
            let received = nervix_primitives::select! {
                received = received => received?,
                reset = poll_fn(|context| writer.stream.poll_reset(context)) => {
                    reset.map_err(TransportError::from)?;
                    return Ok(());
                }
            };
            let Some(admission) = received else {
                break;
            };
            if let Some(admission) = admission {
                peer.relay_owner.retire_outbound_admission(&admission.key);
            }
            applied = applied
                .checked_add(1)
                .assured("a stream carries fewer than u64::MAX frames");
            unconfirmed_receipts = unconfirmed_receipts
                .checked_add(1)
                .assured("bounded coalesced receipt count fits in u64");
            if unconfirmed_receipts >= MAX_COALESCED_RECEIPTS || !reader.has_buffered_frame() {
                let receipt = wire::encode_rkyv(
                    &self.executor,
                    class.charge(),
                    class.control_body_limit(&self.executor),
                    AcknowledgementReceipt { applied },
                )
                .await?;
                writer.send_frame(receipt, false).await?;
                unconfirmed_receipts = 0;
            }
        }
        if unconfirmed_receipts > 0 {
            let receipt = wire::encode_rkyv(
                &self.executor,
                class.charge(),
                class.control_body_limit(&self.executor),
                AcknowledgementReceipt { applied },
            )
            .await?;
            writer.send_frame(receipt, false).await?;
        }
        writer.finish()?;
        Ok(())
    }
}
