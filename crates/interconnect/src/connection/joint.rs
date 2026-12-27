//! One long-lived stream per peer and semantic isolation lane.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The joint stream this node keeps open to each peer for each `(PoolClass,
//!   RequestSubquota)` lane: where callers hand requests, one-way controls and relay admission
//!   operations over, which caller opens the stream, when callers stop finding it, and the HTTP/2
//!   stream beneath both of its ends.
//! - **Depends on.** The parent transport's stream leases, tasks, request handlers, relay owners,
//!   the frames of duplex streams, the bounded wire codecs and execution admission.
//! - **Must not know.** What a request asks for, why its answer takes long, or whether its caller
//!   asks again after a failure.
//!
//! Every metadata/RPC lane holds at most one active stream per peer plus one replacement while the
//! previous closes (`STREAMS_PER_LANE = 2`). Callers share their lane's stream without holding an
//! HTTP/2 stream slot per request, so slow links pipeline at the pace of HTTP/2 flow control
//! rather than stalling behind hand-picked stream counts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{fmt, future::poll_fn, hash::RandomState, pin::Pin};

use bytes::Bytes;
use error_stack::Report;
use h2::{RecvStream, client::ResponseFuture, server};
use http::{Response, StatusCode, Version};
use nervix_execution::{ChargedBytes, DataKind, Executor, MemoryClass, Reservation};
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    sync::{Arc, CancellationToken, Notify, StdArc, mpsc, oneshot},
    task::TaskTracker,
};
use nervix_recovery::NoReceiver as _;
use tracing::debug;

use self::{
    answering::{JointResponder, RelayAdmissionHandled, RelayRetirement, answer_joint_requests},
    asking::AskingTask,
};
use super::{
    FrameReader, InboundPeer, JOINT_PATH, RelayChannelWatermarks, RelayControl, RelayPeerOwner,
    StreamLease, TransportState, duplex::FrameWriter, until_reset,
};
use crate::{
    ControlEnvelope, Envelope, InterconnectRequest, PoolClass, RelayAdmissionStatus,
    RelayChannelRetention, RelayDelivery, RequestError, RequestSubquota, TransportError,
    observation::StreamResetReason,
    request::{HandledResponse, RemoteRequestFailure, RequestEnvelope, RkyvMessage as _},
    wire::{self, RelayAdmissionRequest, RelayAdmissionResponse},
};

mod answering;
mod asking;

#[cfg(all(test, feature = "shuttle"))]
pub(super) mod modeled_stream;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks;

/// How many requests wait at a stream's entrance for its task to take them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one queued call is the entrance's backpressure contract: the stream's task \
                  takes one call at a time, and every other caller keeps its own until then"
    )
)]
const ENTRANCE_CAPACITY: usize = 1;

/// The caller chooses whether this operation names a node or an exact authenticated process.
/// The ordinary node operation retains no additional future state.
pub(crate) trait PeerProcessFence: Copy + Send + Sync {
    fn expected_epoch(self) -> Option<u64>;
}

impl PeerProcessFence for () {
    fn expected_epoch(self) -> Option<u64> {
        None
    }
}

impl PeerProcessFence for u64 {
    fn expected_epoch(self) -> Option<u64> {
        Some(self)
    }
}

/// The direction of a joint stream its holder writes.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each end of a joint stream writes one frame for every request or answer"
    )
)]
pub(super) trait FrameSink: Send {
    /// Writes one whole frame. Its caller waits for it to the end: a frame written in part breaks
    /// the stream.
    fn send(
        &mut self,
        frame: ChargedBytes,
    ) -> impl Future<Output = Result<(), Report<TransportError>>> + Send;

    /// Ends the direction after the frames written so far.
    fn end(&mut self) -> Result<(), Report<TransportError>>;

    /// Resolves once the peer resets the stream or the connection under it ends. Used on the
    /// answering end while no answer is actively being written, so a peer reset immediately ends
    /// in-flight reads and handlers.
    fn reset(&mut self) -> impl Future<Output = Result<(), Report<TransportError>>> + Send {
        std::future::pending()
    }
}

/// The direction of a joint stream its holder reads.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each end of a joint stream reads one frame for every request or answer"
    )
)]
pub(super) trait FrameSource: Send {
    /// The next whole frame, or `None` once the peer ended its direction. Its caller waits for it to
    /// the end: a frame read in part is lost.
    fn next(
        &mut self,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, Report<TransportError>>> + Send;
}

/// The connection an open joint stream travels on. Dropping it gives the stream's place back.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a joint stream looks at its connection before every request it sends, to say \
                  whether later requests may still find it"
    )
)]
pub(super) trait JointConnection: Send + Sync {
    /// Whether the connection still takes new streams. One that takes none, because this node or
    /// its peer replaces it, still finishes the streams it carries.
    fn takes_new_streams(&self) -> bool;

    /// Records that the stream broke while callers waited for its answers.
    fn stream_broke(&self, failure: &TransportError);

    /// The authenticated process epoch of the peer bound to this connection.
    fn peer_epoch(&self) -> u64 {
        0
    }

    /// The relay protocol owner bound to this connection, when it carries relay operations.
    fn relay_owner(&self) -> Option<&StdArc<RelayPeerOwner>> {
        None
    }

    /// Test-only hook to break the connection when an armed link-break names `peer` and `request`.
    #[cfg(feature = "testing")]
    fn break_armed_link_for_test(
        &self,
        _peer: &ClusterNodeName,
        _request: &'static str,
    ) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Opens one stream for one semantic lane to a peer.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a call that finds no open stream for its lane opens one"
    )
)]
pub(super) trait JointCarrier: Sized + Send + 'static {
    type Requests: FrameSink;
    type Answers: FrameSource;
    type Connection: JointConnection;

    /// Opens the stream without waiting for the peer to answer the opening, so the first request
    /// leaves with it.
    fn open(
        self,
    ) -> impl Future<Output = Result<OpenedJointStream<Self>, Report<TransportError>>> + Send;
}

/// The joint stream a carrier opens.
pub(super) type OpenedJointStream<C> = JointStream<
    <C as JointCarrier>::Requests,
    <C as JointCarrier>::Answers,
    <C as JointCarrier>::Connection,
>;

/// One open joint stream, as its asking end holds it.
pub(super) struct JointStream<Requests, Answers, Connection> {
    pub(super) requests: Requests,
    pub(super) answers: Answers,
    pub(super) connection: Connection,
}

/// What a typed request caller of a joint stream receives.
type JointResult<M> = Result<<M as InterconnectRequest>::Response, Report<RequestError>>;

pub(super) type EncodedRequestFuture =
    Pin<Box<dyn Future<Output = Result<RequestEnvelope, Report<TransportError>>> + Send>>;

pub(super) type DeliverFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Encodes one typed request when the stream's writer is ready to write it.
pub(super) trait RequestEncoder: Send + 'static {
    #[cfg(feature = "testing")]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "returns the static wire name of the typed request without synchronization"
        )
    )]
    fn name(&self) -> &'static str;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "serializes one recurring typed request onto its lane's joint stream"
        )
    )]
    fn encode(self: Box<Self>, executor: Executor) -> EncodedRequestFuture;
}

struct TypedRequestEncoder<M: InterconnectRequest> {
    message: M,
}

impl<M: InterconnectRequest> RequestEncoder for TypedRequestEncoder<M> {
    #[cfg(feature = "testing")]
    fn name(&self) -> &'static str {
        M::NAME
    }

    fn encode(self: Box<Self>, executor: Executor) -> EncodedRequestFuture {
        Box::pin(async move {
            let payload_limit = M::CLASS.payload_limit(&executor);
            let (payload, payload_charge) = self
                .message
                .encode_rkyv(executor, M::CLASS, payload_limit)
                .await?;
            // The frame's encoding copies the payload, whose charge is given back first, so the
            // encoding never waits for room while holding it. The stream encodes one request at
            // a time, which bounds the copy.
            drop(payload_charge);
            Ok(RequestEnvelope {
                class: M::CLASS,
                request: M::NAME.to_string(),
                payload,
            })
        })
    }
}

/// Decodes one typed response and hands it to its waiting caller.
pub(super) trait ResponseDeliverer: Send + 'static {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "checks whether the caller's oneshot channel is closed on the recurring send \
                      path"
        )
    )]
    fn is_closed(&self) -> bool;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "delivers one request error over the caller's oneshot channel on the \
                      recurring path"
        )
    )]
    fn fail(self: Box<Self>, error: Report<RequestError>);

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "decodes one recurring typed response and delivers it to its waiting caller"
        )
    )]
    fn deliver(
        self: Box<Self>,
        executor: Executor,
        peer: ClusterNodeName,
        result: Result<Vec<u8>, RemoteRequestFailure>,
    ) -> DeliverFuture;
}

struct TypedResponseDeliverer<M: InterconnectRequest> {
    answer: oneshot::Sender<JointResult<M>>,
}

impl<M: InterconnectRequest> ResponseDeliverer for TypedResponseDeliverer<M> {
    fn is_closed(&self) -> bool {
        self.answer.is_closed()
    }

    fn fail(self: Box<Self>, error: Report<RequestError>) {
        self.answer
            .send(Err(error))
            .means_peer_left("caller of a joint stream");
    }

    fn deliver(
        self: Box<Self>,
        executor: Executor,
        peer: ClusterNodeName,
        result: Result<Vec<u8>, RemoteRequestFailure>,
    ) -> DeliverFuture {
        Box::pin(async move {
            let decoded = match result {
                Ok(payload) => match M::Response::decode_rkyv(executor, M::CLASS, payload).await {
                    Ok((response, _response_charge)) => Ok(response),
                    Err(error) => {
                        Err(error.change_context(RequestError::Decode { request: M::NAME }))
                    }
                },
                Err(failure) => Err(Report::new(RequestError::RemoteRejected {
                    node: peer,
                    request: M::NAME,
                    failure,
                })),
            };
            self.answer
                .send(decoded)
                .means_peer_left("caller of a joint stream");
        })
    }
}

/// One caller's operation and the way back to it on a lane's joint stream.
pub(super) enum JointCall {
    Request {
        name: &'static str,
        expected_epoch: Option<u64>,
        encoder: Box<dyn RequestEncoder>,
        deliverer: Box<dyn ResponseDeliverer>,
    },
    Control {
        control: Box<ControlEnvelope>,
        answer: oneshot::Sender<Result<(), Report<TransportError>>>,
    },
    RelayAdmission {
        cancel: bool,
        sender_epoch: u64,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
        answer: oneshot::Sender<Result<RelayAdmissionStatus, Report<TransportError>>>,
    },
}

impl JointCall {
    pub(super) fn is_closed(&self) -> bool {
        match self {
            Self::Request { deliverer, .. } => deliverer.is_closed(),
            Self::Control { answer, .. } => answer.is_closed(),
            Self::RelayAdmission { answer, .. } => answer.is_closed(),
        }
    }
}

/// Where callers hand operations of one lane's joint stream over to the stream's task.
#[derive(Clone)]
struct JointEntrance {
    calls: mpsc::Sender<JointCall>,
    /// Wakes the stream's task when a caller stops waiting for its answer. A caller waits for its
    /// answer after it left the entrance, and the task outlives it, so the three share the wakeup.
    departures: Arc<Notify>,
}

/// The peer and semantic isolation lane a joint stream serves.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct JointStreamKey {
    pub(super) peer: ClusterNodeName,
    pub(super) class: PoolClass,
    pub(super) subquota: RequestSubquota,
}

/// The joint streams that take this node's calls: at most one entrance for each peer and lane.
///
/// A call that finds no open stream for its lane opens one. The stream's task alone takes its
/// entrance away again: once nobody waits for an answer on it, once its connection takes no new
/// stream, or once it broke. The next call then opens the next stream, while one whose connection
/// is being replaced still finishes the calls it carries.
#[derive(Clone)]
pub(super) struct JointStreams {
    /// Shared with the task of every stream, which takes the stream's entrance away.
    shared: Arc<SharedJointStreams>,
}

struct SharedJointStreams {
    entrances: DashMap<JointStreamKey, JointEntrance, RandomState>,
    executor: Executor,
    tasks: TaskTracker,
    /// Ends every stream when its transport stops, as it ends every caller's wait.
    stopping: CancellationToken,
}

/// How a caller's operation reached a joint stream.
enum HandedOver {
    /// It opened the stream, whose task has it now.
    Opened(Arc<Notify>),
    /// The stream is open already and takes the call at its entrance.
    Found(JointEntrance, JointCall),
}

impl JointStreams {
    pub(super) fn new(executor: Executor, tasks: TaskTracker, stopping: CancellationToken) -> Self {
        Self {
            shared: Arc::new(SharedJointStreams {
                entrances: DashMap::default(),
                executor,
                tasks,
                stopping,
            }),
        }
    }

    /// Sends `message` on its lane's joint stream to `peer`, which `carrier` opens when there is
    /// none, and waits for the answer. A caller that stops waiting withdraws its request.
    pub(super) async fn ask<M, F, C>(
        &self,
        peer: &ClusterNodeName,
        message: M,
        fence: F,
        carrier: impl Fn() -> C,
    ) -> JointResult<M>
    where
        M: InterconnectRequest,
        F: PeerProcessFence,
        C: JointCarrier,
    {
        let (answer, answered) = oneshot::channel();
        let call = JointCall::Request {
            name: M::NAME,
            expected_epoch: fence.expected_epoch(),
            encoder: Box::new(TypedRequestEncoder { message }),
            deliverer: Box::new(TypedResponseDeliverer::<M> { answer }),
        };
        let key = JointStreamKey {
            peer: peer.clone(),
            class: M::CLASS,
            subquota: M::SUBQUOTA,
        };
        let departures = self.submit(key, call, &carrier).await;
        let awaited = AwaitedAnswer {
            answer: answered,
            departures,
            answered: false,
        };
        match awaited.answer().await {
            Some(result) => result,
            // A stream's task answers every request it took, unless the transport stops.
            None => Err(Report::new(RequestError::ShuttingDown {
                node: peer.clone(),
                request: M::NAME,
            })),
        }
    }

    /// Sends a one-way `ControlEnvelope` on its pool's shared joint stream to `peer` and waits
    /// until the peer queues it for its application.
    pub(super) async fn send_control<C>(
        &self,
        peer: &ClusterNodeName,
        control: ControlEnvelope,
        carrier: impl Fn() -> C,
    ) -> Result<(), Report<TransportError>>
    where
        C: JointCarrier,
    {
        let (answer, answered) = oneshot::channel();
        let class = control.pool_class();
        let call = JointCall::Control {
            control: Box::new(control),
            answer,
        };
        let key = JointStreamKey {
            peer: peer.clone(),
            class,
            subquota: RequestSubquota::Shared,
        };
        let departures = self.submit(key, call, &carrier).await;
        let awaited = AwaitedAnswer {
            answer: answered,
            departures,
            answered: false,
        };
        match awaited.answer().await {
            Some(result) => result,
            None => Err(Report::new(TransportError::ShuttingDown)),
        }
    }

    /// Sends a relay cancellation (`cancel = true`, on `Cancellation`) or admission status query
    /// (`cancel = false`, on `Liveness`) on its lane's joint stream to `peer`.
    pub(super) async fn relay_admission<C>(
        &self,
        peer: &ClusterNodeName,
        cancel: bool,
        sender_epoch: u64,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
        carrier: impl Fn() -> C,
    ) -> Result<RelayAdmissionStatus, Report<TransportError>>
    where
        C: JointCarrier,
    {
        let (answer, answered) = oneshot::channel();
        let subquota = if cancel {
            RequestSubquota::Cancellation
        } else {
            RequestSubquota::Liveness
        };
        let call = JointCall::RelayAdmission {
            cancel,
            sender_epoch,
            delivery,
            timing,
            answer,
        };
        let key = JointStreamKey {
            peer: peer.clone(),
            class: PoolClass::Management,
            subquota,
        };
        let departures = self.submit(key, call, &carrier).await;
        let awaited = AwaitedAnswer {
            answer: answered,
            departures,
            answered: false,
        };
        match awaited.answer().await {
            Some(result) => result,
            None => Err(Report::new(TransportError::ShuttingDown)),
        }
    }

    async fn submit<C: JointCarrier>(
        &self,
        key: JointStreamKey,
        mut call: JointCall,
        carrier: &impl Fn() -> C,
    ) -> Arc<Notify> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let (entrance, handed_back) = match self.hand_over(&key, call, carrier) {
                HandedOver::Opened(departures) => return departures,
                HandedOver::Found(entrance, call) => (entrance, call),
            };
            match entrance.calls.send(handed_back).await {
                Ok(()) => return entrance.departures,
                // The stream takes no more calls, and its entrance is gone already.
                Err(mpsc::error::SendError(returned)) => call = returned,
            }
        }
    }

    /// Finds the entrance of the open stream for `key`, or opens a stream with `call` as its first
    /// operation.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one peer and one semantic isolation lane",
            bound = "one synchronous entry per lane call, and at most one entrance per key",
            reason = "a call finds the open stream it shares with its lane, or opens it"
        ),
        nervix::dispatch(reason = "the caller supplies the synchronous construction of the \
                                   carrier that opens the stream; it hands over its own handles \
                                   and reaches no shared state")
    )]
    fn hand_over<C>(
        &self,
        key: &JointStreamKey,
        call: JointCall,
        carrier: &impl Fn() -> C,
    ) -> HandedOver
    where
        C: JointCarrier,
    {
        let departures = Arc::new(Notify::new());
        let calls = match self.shared.entrances.entry(key.clone()) {
            Entry::Occupied(open) => {
                return HandedOver::Found(open.get().clone(), call);
            }
            Entry::Vacant(vacant) => {
                let (calls, taken) = mpsc::channel(ENTRANCE_CAPACITY);
                vacant.insert(JointEntrance {
                    calls,
                    departures: Arc::clone(&departures),
                });
                taken
            }
        };
        let task = AskingTask::new(self.clone(), key.clone(), calls, Arc::clone(&departures));
        self.shared.tasks.spawn(task.run(carrier(), call));
        HandedOver::Opened(departures)
    }
}

/// A stream's place among the ones callers find. Dropping it takes the entrance away.
struct EntrancePlace {
    streams: JointStreams,
    key: JointStreamKey,
}

impl Drop for EntrancePlace {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one open joint stream",
            bound = "one removal for each stream",
            reason = "a stream that takes no further call stops being found"
        )
    )]
    fn drop(&mut self) {
        self.streams.shared.entrances.remove(&self.key);
    }
}

/// A caller's wait for the answer to an operation it handed over. Dropping it before the answer
/// came makes the stream's task withdraw the operation.
struct AwaitedAnswer<T> {
    answer: oneshot::Receiver<T>,
    departures: Arc<Notify>,
    answered: bool,
}

impl<T> AwaitedAnswer<T> {
    /// The answer, or `None` when the stream's task ended without one.
    async fn answer(mut self) -> Option<T> {
        let answer = (&mut self.answer).await.ok();
        self.answered = true;
        answer
    }
}

impl<T> Drop for AwaitedAnswer<T> {
    fn drop(&mut self) {
        if !self.answered {
            // The task looks for callers that left once it wakes, so this one leaves first.
            self.answer.close();
            self.departures.notify_one();
        }
    }
}

/// What ended a joint stream, as the report of each caller that still waited holds it. A stream
/// ends once however many callers it had, so they share the one report of its end.
#[derive(Debug, Clone)]
pub(super) struct JointStreamFailure(StdArc<Report<TransportError>>);

impl fmt::Display for JointStreamFailure {
    /// The report's own rendering: its message, or with `{:#}` the chain beneath it.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

/// The report's frames are not standard errors, so nothing is offered as a source.
impl std::error::Error for JointStreamFailure {}

/// Opens a joint stream on this transport's connection to a peer.
struct LeasedCarrier {
    state: TransportState,
    peer: ClusterNodeName,
    class: PoolClass,
    subquota: RequestSubquota,
}

impl JointCarrier for LeasedCarrier {
    type Requests = FrameWriter;
    type Answers = PeerAnswers;
    type Connection = StreamLease;

    async fn open(self) -> Result<OpenedJointStream<Self>, Report<TransportError>> {
        let lease = self
            .state
            .lease(&self.peer, self.class, self.subquota, None)
            .await?;
        let opening = match lease.connection.open_frame_stream(JOINT_PATH).await {
            Ok(opening) => opening,
            Err(error) => {
                lease.stream_broke(error.current_context());
                return Err(error);
            }
        };
        Ok(JointStream {
            requests: opening.writer,
            answers: PeerAnswers {
                state: self.state,
                class: self.class,
                response: opening.response,
                accepted: None,
            },
            connection: lease,
        })
    }
}

impl JointConnection for StreamLease {
    fn takes_new_streams(&self) -> bool {
        self.connection.takes_new_streams()
    }

    fn stream_broke(&self, failure: &TransportError) {
        self.state
            .observations
            .stream_reset(self.released.class, StreamResetReason::of(failure));
    }

    fn peer_epoch(&self) -> u64 {
        self.connection.peer_epoch
    }

    fn relay_owner(&self) -> Option<&StdArc<RelayPeerOwner>> {
        self.connection.relay_owner.as_ref()
    }

    #[cfg(feature = "testing")]
    async fn break_armed_link_for_test(&self, peer: &ClusterNodeName, request: &'static str) {
        self.state
            .break_armed_link_for_test(peer, request, self)
            .await;
    }
}

impl FrameSink for FrameWriter {
    async fn send(&mut self, frame: ChargedBytes) -> Result<(), Report<TransportError>> {
        self.send_frame(frame, false).await
    }

    fn end(&mut self) -> Result<(), Report<TransportError>> {
        self.finish()
    }
}

/// The answers a peer writes on a joint stream this node opened.
struct PeerAnswers {
    state: TransportState,
    class: PoolClass,
    response: ResponseFuture,
    /// The peer's direction of the stream, which it opens with its first answer.
    accepted: Option<FrameReader>,
}

impl FrameSource for PeerAnswers {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, Report<TransportError>> {
        let answers = match &mut self.accepted {
            Some(answers) => answers,
            None => {
                let response = (&mut self.response).await.map_err(TransportError::from)?;
                let answers = self.state.accepted_frames(self.class, response).await?;
                let answers = FrameReader::open(
                    &self.state.executor,
                    self.class.charge(),
                    self.class.control_body_limit(&self.state.executor),
                    answers,
                )
                .await?;
                self.accepted.insert(answers)
            }
        };
        answers.next_frame().await
    }
}

impl FrameSource for FrameReader {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, Report<TransportError>> {
        self.next_frame().await
    }
}

/// The answers this node writes on a joint stream a peer opened.
struct OwnAnswers {
    respond: server::SendResponse<Bytes>,
    /// This node's direction of the stream, which its first answer opens.
    accepted: Option<FrameWriter>,
}

impl OwnAnswers {
    fn acceptance() -> Result<Response<()>, Report<TransportError>> {
        Response::builder()
            .status(StatusCode::OK)
            .version(Version::HTTP_2)
            .body(())
            .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Http))
    }
}

impl FrameSink for OwnAnswers {
    async fn send(&mut self, frame: ChargedBytes) -> Result<(), Report<TransportError>> {
        let answers = match &mut self.accepted {
            Some(answers) => answers,
            None => {
                let answers = self
                    .respond
                    .send_response(Self::acceptance()?, false)
                    .map_err(TransportError::from)?;
                self.accepted.insert(FrameWriter::new(answers))
            }
        };
        answers.send_frame(frame, false).await
    }

    fn end(&mut self) -> Result<(), Report<TransportError>> {
        match &mut self.accepted {
            Some(answers) => answers.finish(),
            None => {
                self.respond
                    .send_response(Self::acceptance()?, true)
                    .map_err(TransportError::from)?;
                Ok(())
            }
        }
    }

    async fn reset(&mut self) -> Result<(), Report<TransportError>> {
        let reset = match &mut self.accepted {
            Some(answers) => poll_fn(|context| answers.stream.poll_reset(context)).await,
            None => poll_fn(|context| self.respond.poll_reset(context)).await,
        };
        match reset {
            Ok(_reason) => Ok(()),
            Err(error) => Err(Report::new(TransportError::from(error))),
        }
    }
}

struct TransportJointResponder<'a> {
    state: &'a TransportState,
    peer: InboundPeer,
}

impl JointResponder for TransportJointResponder<'_> {
    fn handle_request(
        &self,
        request: RequestEnvelope,
    ) -> Pin<Box<dyn Future<Output = HandledResponse> + Send + '_>> {
        Box::pin(async move {
            self.state
                .requests
                .handle(
                    &self.state.executor,
                    self.peer.node_id.clone(),
                    self.peer.advertised_host.clone(),
                    self.peer.process_epoch,
                    request,
                )
                .await
        })
    }

    fn deliver_control(
        &self,
        control: ControlEnvelope,
        charge: Reservation,
    ) -> Pin<Box<dyn Future<Output = Result<(), RemoteRequestFailure>> + Send + '_>> {
        Box::pin(async move {
            if control.pool_class() != self.peer.class {
                return Err(RemoteRequestFailure::WrongPoolClass {
                    expected: control.pool_class(),
                    actual: self.peer.class,
                });
            }
            self.state
                .deliver_incoming(
                    self.peer.addr,
                    self.peer.node_id.clone(),
                    Envelope::Control(control),
                    Some(charge),
                )
                .await
                .map_err(|_| RemoteRequestFailure::ExecutionPoolClosed {
                    class: self.peer.class,
                })
        })
    }

    fn handle_relay_admission(
        &self,
        cancel: bool,
        request: RelayAdmissionRequest,
    ) -> Pin<
        Box<dyn Future<Output = Result<RelayAdmissionHandled, RemoteRequestFailure>> + Send + '_>,
    > {
        Box::pin(async move {
            if self.peer.class != PoolClass::Management {
                return Err(RemoteRequestFailure::WrongPoolClass {
                    expected: PoolClass::Management,
                    actual: self.peer.class,
                });
            }
            let (status, retirement) = if request.sender_epoch != self.peer.process_epoch
                || request.receiver_epoch != self.state.process_epoch
            {
                (RelayAdmissionStatus::Indeterminate, None)
            } else {
                request.ack_timing.validate().map_err(|error| {
                    RemoteRequestFailure::InvalidPayload(format!(
                        "invalid relay ack timing: {error}"
                    ))
                })?;
                let retention = RelayChannelRetention::captured_by(request.ack_timing);
                let attempt = self.state.relay_attempt_key(
                    self.peer.node_id.clone(),
                    request.sender_epoch,
                    request.delivery,
                );
                let control = if cancel {
                    let fence = match self
                        .state
                        .executor
                        .reserve(
                            DataKind::Transfer,
                            RelayChannelWatermarks::watermark_charge(),
                        )
                        .await
                    {
                        Ok(note) => Some(note),
                        Err(refusal) => {
                            debug!(
                                error = %format_args!("{refusal:#}"),
                                "the node's total cannot take a cancelled position's fence"
                            );
                            None
                        }
                    };
                    RelayControl::Cancel { fence }
                } else {
                    RelayControl::Status
                };
                let answer = self.peer.relay_owner.control(&attempt, retention, control);
                if answer.shortens_sweep {
                    self.state.relay_retention_changed.notify_one();
                }
                let retirement = if answer.status.is_terminal() {
                    answer.record.map(|record| RelayRetirement {
                        record,
                        status: answer.status.clone(),
                    })
                } else {
                    None
                };
                (answer.status, retirement)
            };
            let encoded = wire::encode_rkyv_payload(
                &self.state.executor,
                MemoryClass::Management.into(),
                self.state.executor.limits().management_event_bytes.as_u64(),
                RelayAdmissionResponse {
                    receiver_epoch: self.state.process_epoch,
                    status,
                },
            )
            .await
            .map_err(|error| RemoteRequestFailure::ResponseEncode(error.to_string()))?;
            let (payload, charge) = encoded.into_parts();
            drop(charge);
            Ok(RelayAdmissionHandled {
                payload,
                retirement,
            })
        })
    }

    fn finish_relay_retirement(&self, retirement: RelayRetirement) {
        self.state
            .retire_relay_record(&retirement.record, retirement.status);
    }
}

impl TransportState {
    /// Sends `message` on its lane's joint stream to `node` and waits for the answer for as long
    /// as the peer and that stream live.
    pub(crate) async fn request_jointly<M: InterconnectRequest, F: PeerProcessFence>(
        &self,
        node: &ClusterNodeName,
        message: M,
        fence: F,
    ) -> Result<M::Response, Report<RequestError>> {
        let carrier = || LeasedCarrier {
            state: self.clone(),
            peer: node.clone(),
            class: M::CLASS,
            subquota: M::SUBQUOTA,
        };
        self.joint_streams.ask(node, message, fence, carrier).await
    }

    /// Sends a one-way `ControlEnvelope` on its pool's shared joint stream to `node`.
    pub(crate) async fn send_control_jointly(
        &self,
        node: &ClusterNodeName,
        control: ControlEnvelope,
    ) -> Result<(), Report<TransportError>> {
        let class = control.pool_class();
        let carrier = || LeasedCarrier {
            state: self.clone(),
            peer: node.clone(),
            class,
            subquota: RequestSubquota::Shared,
        };
        self.joint_streams
            .send_control(node, control, carrier)
            .await
    }

    /// Sends a relay cancellation or admission status query on its management lane's joint stream
    /// to `node`.
    pub(crate) async fn relay_admission_jointly(
        &self,
        node: &ClusterNodeName,
        cancel: bool,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) -> Result<RelayAdmissionStatus, Report<TransportError>> {
        let subquota = if cancel {
            RequestSubquota::Cancellation
        } else {
            RequestSubquota::Liveness
        };
        let carrier = || LeasedCarrier {
            state: self.clone(),
            peer: node.clone(),
            class: PoolClass::Management,
            subquota,
        };
        self.joint_streams
            .relay_admission(node, cancel, self.process_epoch, delivery, timing, carrier)
            .await
    }

    /// Answers the requests a peer sends on a joint stream it opened, until the peer ends it.
    pub(super) async fn handle_joint_requests(
        &self,
        peer: InboundPeer,
        requests: RecvStream,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        let opening = FrameReader::open(
            &self.executor,
            peer.class.charge(),
            peer.class.control_body_limit(&self.executor),
            requests,
        );
        let Some(requests) = until_reset(&mut respond, opening).await? else {
            return Ok(());
        };
        let answers = OwnAnswers {
            respond,
            accepted: None,
        };
        let class = peer.class;
        let responder = TransportJointResponder { state: self, peer };
        let answered =
            answer_joint_requests(&self.executor, class, requests, answers, &responder).await;
        match answered {
            // A peer drops the stream once nobody there waits for an answer it still owes.
            Err(error) if error.current_context().is_peer_reset() => Ok(()),
            answered => answered,
        }
    }
}
