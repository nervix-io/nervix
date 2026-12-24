//! One stream that all of a node's requests of a kind to the same peer share.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The joint stream this node has open to each peer for each request kind that travels
//!   on one: where a caller hands its request over, which caller opens the stream, when callers stop
//!   finding it, and the HTTP/2 stream beneath both of its ends.
//! - **Depends on.** The parent transport's stream leases, tasks and request handlers, the frames of
//!   duplex streams, the bounded wire codecs and execution admission.
//! - **Must not know.** What a request asks for, why its answer takes long, or whether its caller
//!   asks again after a failure.
//!
//! A request with a stream of its own holds one of its peer's few stream slots until it is answered.
//! Requests whose answers wait for each other can hold all of them, and then none is ever answered.
//! A request on a joint stream holds no slot: the stream has one, and carries as many unanswered
//! requests as their kind allows. Neither of its ends ([`asking`] and [`answering`]) lets a request
//! that the stream has taken wait for the answer to another.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    any::{Any, TypeId},
    fmt,
    hash::RandomState,
};

use bytes::Bytes;
use error_stack::Report;
use h2::{RecvStream, client::ResponseFuture, server};
use http::{Response, StatusCode, Version};
use meticulous::OptionExt as _;
use nervix_execution::{ChargedBytes, Executor};
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    sync::{Arc, CancellationToken, Notify, StdArc, mpsc, oneshot},
    task::TaskTracker,
};

use self::{answering::answer_joint_requests, asking::AskingTask};
use super::{
    FrameReader, InboundPeer, JOINT_PATH, StreamLease, TransportState, duplex::FrameWriter,
    until_reset,
};
use crate::{
    InterconnectRequest, PoolClass, RequestError, RequestSubquota, TransportError,
    UnansweredRequests, observation::StreamResetReason,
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
        reason = "one queued request is the entrance's backpressure contract: the stream's task \
                  takes one request at a time, and every other caller keeps its own until then"
    )
)]
const ENTRANCE_CAPACITY: usize = 1;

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
}

/// Opens one stream for the requests of a kind to a peer.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a request that finds no open stream of its kind opens one, as a request with a \
                  stream of its own always does"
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

/// What a caller of a joint stream receives.
type JointResult<M> = Result<<M as InterconnectRequest>::Response, Report<RequestError>>;

/// One caller's request and the way back to it.
struct JointCall<M: InterconnectRequest> {
    message: M,
    answer: oneshot::Sender<JointResult<M>>,
}

/// Where callers hand the requests of one joint stream over to the stream's task.
struct JointEntrance<M: InterconnectRequest> {
    calls: mpsc::Sender<JointCall<M>>,
    /// Wakes the stream's task when a caller stops waiting for its answer. A caller waits for its
    /// answer after it left the entrance, and the task outlives it, so the three share the wakeup.
    departures: Arc<Notify>,
}

impl<M: InterconnectRequest> Clone for JointEntrance<M> {
    fn clone(&self) -> Self {
        Self {
            calls: self.calls.clone(),
            departures: Arc::clone(&self.departures),
        }
    }
}

/// The peer a joint stream leads to, and the type of the requests it carries.
#[derive(Clone, PartialEq, Eq, Hash)]
struct JointStreamKey {
    peer: ClusterNodeName,
    request: TypeId,
}

/// The joint streams that take this node's requests: at most one for each peer and request type.
///
/// A request that finds no stream of its kind opens one. The stream's task alone takes its entrance
/// away again: once nobody waits for an answer on it, once its connection takes no new stream, or
/// once it broke. The next request then opens the next stream, while one whose connection is being
/// replaced still finishes the requests it carries. So no request waits for the answer to another
/// one because their connection is being replaced.
#[derive(Clone)]
pub(super) struct JointStreams {
    /// Shared with the task of every stream, which takes the stream's entrance away.
    shared: Arc<SharedJointStreams>,
}

struct SharedJointStreams {
    /// Each value is the `JointEntrance` of the request type its key names.
    entrances: DashMap<JointStreamKey, Box<dyn Any + Send + Sync>, RandomState>,
    executor: Executor,
    tasks: TaskTracker,
    /// Ends every stream when its transport stops, as it ends every caller's wait.
    stopping: CancellationToken,
}

/// How a caller's request reached a joint stream.
enum HandedOver<M: InterconnectRequest> {
    /// It opened the stream, whose task has it now.
    Opened(Arc<Notify>),
    /// The stream is open already and takes the request at its entrance.
    Found(JointEntrance<M>, JointCall<M>),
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

    /// Sends `message` on the joint stream of its kind to `peer`, which `carrier` opens when there
    /// is none, and waits for the answer. The stream takes the request once no more than
    /// `unanswered` allows would wait there. A caller that stops waiting withdraws its request.
    pub(super) async fn ask<M, C>(
        &self,
        peer: &ClusterNodeName,
        message: M,
        unanswered: UnansweredRequests,
        carrier: impl Fn() -> C,
    ) -> JointResult<M>
    where
        M: InterconnectRequest,
        C: JointCarrier,
    {
        let (answer, answered) = oneshot::channel();
        let mut call = JointCall { message, answer };
        let departures = loop {
            nervix_primitives::task::consume_budget().await;
            let (entrance, handed_back) = match self.hand_over(peer, call, unanswered, &carrier) {
                HandedOver::Opened(departures) => break departures,
                HandedOver::Found(entrance, call) => (entrance, call),
            };
            match entrance.calls.send(handed_back).await {
                Ok(()) => break entrance.departures,
                // The stream takes no more requests, and its entrance is gone already.
                Err(mpsc::error::SendError(returned)) => call = returned,
            }
        };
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

    /// Finds the entrance of the open stream to `peer`, or opens a stream with `call` as its first
    /// request.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one peer and one joint request kind",
            bound = "one synchronous entry for each request of such a kind, and at most one \
                     entrance for each key",
            reason = "a request finds the open stream it shares with the others of its kind, or \
                      opens it"
        ),
        nervix::dispatch(reason = "the caller supplies the synchronous construction of the \
                                   carrier that opens the stream; it hands over its own handles \
                                   and reaches no shared state")
    )]
    fn hand_over<M, C>(
        &self,
        peer: &ClusterNodeName,
        call: JointCall<M>,
        unanswered: UnansweredRequests,
        carrier: impl Fn() -> C,
    ) -> HandedOver<M>
    where
        M: InterconnectRequest,
        C: JointCarrier,
    {
        let key = JointStreamKey {
            peer: peer.clone(),
            request: TypeId::of::<M>(),
        };
        let departures = Arc::new(Notify::new());
        let calls = match self.shared.entrances.entry(key.clone()) {
            Entry::Occupied(open) => {
                let entrance = open
                    .get()
                    .downcast_ref::<JointEntrance<M>>()
                    .verified("an entrance is kept under the request type it was made for");
                return HandedOver::Found(entrance.clone(), call);
            }
            Entry::Vacant(vacant) => {
                let (calls, taken) = mpsc::channel(ENTRANCE_CAPACITY);
                vacant.insert(Box::new(JointEntrance {
                    calls,
                    departures: Arc::clone(&departures),
                }));
                taken
            }
        };
        let task = AskingTask::new(
            self.clone(),
            key,
            calls,
            Arc::clone(&departures),
            unanswered,
        );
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
            reason = "a stream that takes no further request stops being found"
        )
    )]
    fn drop(&mut self) {
        self.streams.shared.entrances.remove(&self.key);
    }
}

/// A caller's wait for the answer to a request it handed over. Dropping it before the answer came
/// makes the stream's task withdraw the request.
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
struct JointStreamFailure(StdArc<Report<TransportError>>);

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
                    self.class.memory_class(),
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
}

impl TransportState {
    /// Sends `message` on the joint stream of its kind to `node` and waits for the answer for as
    /// long as the peer and that stream live.
    pub(crate) async fn request_jointly<M: InterconnectRequest>(
        &self,
        node: &ClusterNodeName,
        message: M,
        unanswered: UnansweredRequests,
    ) -> Result<M::Response, Report<RequestError>> {
        let carrier = || LeasedCarrier {
            state: self.clone(),
            peer: node.clone(),
            class: M::CLASS,
            subquota: M::SUBQUOTA,
        };
        self.joint_streams
            .ask(node, message, unanswered, carrier)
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
            peer.class.memory_class(),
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
        let answered =
            answer_joint_requests(&self.executor, peer.class, requests, answers, |request| {
                self.requests.handle(
                    &self.executor,
                    peer.node_id.clone(),
                    peer.advertised_host.clone(),
                    peer.process_epoch,
                    request,
                )
            })
            .await;
        match answered {
            // A peer drops the stream once nobody there waits for an answer it still owes.
            Err(error) if error.current_context().is_peer_reset() => Ok(()),
            answered => answered,
        }
    }
}
