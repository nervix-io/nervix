//! Joint streams whose callers come and go, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants that every caller of a joint stream that stays is answered or told why
//!   not, that no caller waits for the answer to another one's request unless their kind says how
//!   many may wait, and that a stream ends with its last caller.
//! - **Depends on.** The production registry of joint streams, both production ends of a stream, and
//!   the modeled streams between them.
//! - **Must not know.** Sockets, stream slots, or what a product request asks for.
//!
//! A caller hands its request over, another one leaves, the connection is replaced and the stream
//! ends in any order. A request handed to a stream that no longer took any would never be answered,
//! which leaves Shuttle with no task to run, and it reports that as a deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_execution::Executor;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicUsize, Ordering},
        watch,
    },
    task::{JoinHandle, TaskTracker},
};
use rkyv::{Archive, Deserialize, Serialize};

use super::{
    JointCarrier, JointConnection, JointStreams, OpenedJointStream,
    modeled_stream::{ModeledPeer, ModeledReader, ModeledWriter, node},
};
use crate::{
    InterconnectRequest, PoolClass, RequestError, RequestStream, RetryEnd, TransportError,
    UnansweredRequests,
};

/// A request whose answer is its own number.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct Numbered {
    number: u64,
    turn: Turn,
}

/// When the peer answers a request.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize)]
enum Turn {
    AtOnce,
    /// At once, and it lets the peer answer everything it holds.
    LettingOthersGo,
    /// Once the peer has a request that lets it go.
    Held,
}

impl InterconnectRequest for Numbered {
    type Response = u64;

    const NAME: &'static str = "test_numbered";
    const STREAM: RequestStream = RequestStream::Joint(UnansweredRequests::AsManyAsAsked);
}

/// One connection between the two nodes, as the streams on it see it.
#[derive(Clone)]
struct ModeledConnection {
    /// Set once the connection takes no new stream.
    replaced: CancellationToken,
    /// Set once the connection breaks, and every stream on it with it.
    broken: CancellationToken,
}

impl ModeledConnection {
    fn new() -> Self {
        Self {
            replaced: CancellationToken::new(),
            broken: CancellationToken::new(),
        }
    }
}

/// One open stream, counted until its asking end drops it.
struct CountedStream {
    connection: ModeledConnection,
    open: Arc<AtomicUsize>,
}

impl CountedStream {
    fn new(connection: ModeledConnection, open: Arc<AtomicUsize>) -> Self {
        open.fetch_add(1, Ordering::AcqRel);
        Self { connection, open }
    }
}

impl Drop for CountedStream {
    fn drop(&mut self) {
        self.open.fetch_sub(1, Ordering::AcqRel);
    }
}

impl JointConnection for CountedStream {
    fn takes_new_streams(&self) -> bool {
        !self.connection.replaced.is_cancelled()
    }

    fn stream_broke(&self, _failure: &TransportError) {}
}

/// Opens a stream on the first connection until that one takes no more, and then on the second.
struct ModeledCarrier {
    first: ModeledConnection,
    peer: Arc<ModeledPeer>,
    open: Arc<AtomicUsize>,
}

impl JointCarrier for ModeledCarrier {
    type Requests = ModeledWriter;
    type Answers = ModeledReader;
    type Connection = CountedStream;

    async fn open(self) -> Result<OpenedJointStream<Self>, Report<TransportError>> {
        let first = &self.first;
        let connection = if first.replaced.is_cancelled() || first.broken.is_cancelled() {
            ModeledConnection::new()
        } else {
            first.clone()
        };
        let broken = connection.broken.clone();
        let stream = CountedStream::new(connection, self.open);
        Ok(ModeledPeer::accept(
            &self.peer,
            node("node-a"),
            stream,
            broken,
        ))
    }
}

/// The requests a peer works on at the same time.
struct AtWork {
    requests: AtomicUsize,
    unanswered: UnansweredRequests,
}

impl AtWork {
    /// Counts one more request until the returned guard goes.
    fn begin(at_work: &Arc<Self>) -> WorkOnRequest {
        let others = at_work.requests.fetch_add(1, Ordering::AcqRel);
        if let UnansweredRequests::AtMost(limit) = at_work.unanswered {
            assert!(
                others < limit.get(),
                "a peer gets no more requests at once than their kind allows"
            );
        }
        WorkOnRequest(Arc::clone(at_work))
    }
}

struct WorkOnRequest(Arc<AtWork>);

impl Drop for WorkOnRequest {
    fn drop(&mut self) {
        self.0.requests.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The node that asks, its joint streams to the peer, and the callers it started.
struct Asking {
    streams: JointStreams,
    unanswered: UnansweredRequests,
    tasks: TaskTracker,
    stopping: CancellationToken,
    first: ModeledConnection,
    peer: Arc<ModeledPeer>,
    /// The streams whose asking end still holds them.
    open: Arc<AtomicUsize>,
}

impl Asking {
    fn new(unanswered: UnansweredRequests) -> Arc<Self> {
        let tasks = TaskTracker::new();
        let stopping = CancellationToken::new();
        let peer = Arc::new(ModeledPeer::new(PoolClass::Commands));
        let (let_go, going) = watch::channel(false);
        let let_go = Arc::new(let_go);
        let at_work = Arc::new(AtWork {
            requests: AtomicUsize::new(0),
            unanswered,
        });
        peer.requests
            .register::<Numbered, _, _>(move |_context, request| {
                let let_go = Arc::clone(&let_go);
                let mut going = going.clone();
                let at_work = Arc::clone(&at_work);
                async move {
                    let _work = AtWork::begin(&at_work);
                    match request.turn {
                        Turn::AtOnce => {}
                        Turn::LettingOthersGo => {
                            let_go.send_replace(true);
                        }
                        Turn::Held => {
                            going
                                .wait_for(|going| *going)
                                .await
                                .assured("the handler keeps the sender beside it");
                        }
                    }
                    request.number
                }
            })
            .assured("the handler registers once");
        Arc::new(Self {
            streams: JointStreams::new(Executor::default(), tasks.clone(), stopping.clone()),
            unanswered,
            tasks,
            stopping,
            first: ModeledConnection::new(),
            peer,
            open: Arc::new(AtomicUsize::new(0)),
        })
    }

    async fn ask(&self, number: u64, turn: Turn) -> Result<u64, Report<RequestError>> {
        let carrier = || ModeledCarrier {
            first: self.first.clone(),
            peer: Arc::clone(&self.peer),
            open: Arc::clone(&self.open),
        };
        self.streams
            .ask(
                &node("node-b"),
                Numbered { number, turn },
                self.unanswered,
                carrier,
            )
            .await
    }

    /// Starts a caller on `asking` that asks each of `requests` after the answer to the one before.
    fn start(
        asking: &Arc<Self>,
        requests: impl IntoIterator<Item = (u64, Turn)>,
    ) -> JoinHandle<Vec<Outcome>> {
        let asking = Arc::clone(asking);
        let requests: Vec<(u64, Turn)> = requests.into_iter().collect();
        nervix_primitives::task::spawn(async move {
            let mut outcomes = Vec::new();
            for (number, turn) in requests {
                nervix_primitives::task::consume_budget().await;
                let answer = asking.ask(number, turn).await;
                outcomes.push(Outcome { number, answer });
            }
            outcomes
        })
    }

    /// Waits until no stream is left and asserts that no caller could still find one.
    async fn ended(&self) {
        self.tasks.close();
        self.tasks.wait().await;
        self.peer.answered_every_stream().await;
        assert!(
            self.streams.shared.entrances.is_empty(),
            "an ended stream leaves no entrance a caller could find"
        );
        assert_eq!(
            self.open.load(Ordering::Acquire),
            0,
            "a stream gives its place back when it ends"
        );
    }
}

/// What a caller learned about the request it numbered.
struct Outcome {
    number: u64,
    answer: Result<u64, Report<RequestError>>,
}

impl Outcome {
    fn assert_answered(self) {
        let answer = self
            .answer
            .assured("a peer whose connection stays up answers every request");
        assert_eq!(
            answer, self.number,
            "a caller gets the answer to its own request"
        );
    }
}

/// Callers come, wait and leave while the connection is replaced. Two requests stay unanswered until
/// a third one reached the peer, whichever of the two connections carries each.
#[test]
fn shuttle_every_caller_that_stays_is_answered_while_others_leave_and_the_connection_is_replaced() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let asking = Asking::new(UnansweredRequests::AsManyAsAsked);
            let held = Asking::start(&asking, [(0, Turn::Held)]);
            let in_turn = Asking::start(&asking, [(1, Turn::AtOnce), (2, Turn::AtOnce)]);
            let leave = CancellationToken::new();
            let leaving = nervix_primitives::task::spawn({
                let asking = Arc::clone(&asking);
                let leave = leave.clone();
                async move {
                    nervix_primitives::select! {
                        biased;
                        _ = leave.cancelled() => {}
                        answer = asking.ask(3, Turn::Held) => {
                            Outcome { number: 3, answer }.assert_answered();
                        }
                    }
                }
            });
            let replacing = nervix_primitives::task::spawn({
                let first = asking.first.clone();
                async move { first.replaced.cancel() }
            });
            let last = Asking::start(&asking, [(4, Turn::LettingOthersGo)]);
            leave.cancel();

            for caller in [held, in_turn, last] {
                nervix_primitives::task::consume_budget().await;
                let outcomes = caller.await.assured("a caller does not panic");
                for outcome in outcomes {
                    outcome.assert_answered();
                }
            }
            leaving.await.assured("a caller that leaves does not panic");
            replacing.await.assured("the replacement does not panic");
            asking.ended().await;
        });
    });
}

/// Callers of a kind that lets one request wait at its peer come and leave. The peer never works on
/// two of their requests, and the caller whose turn is next gets it from one that was answered or
/// left.
#[test]
fn shuttle_a_bounded_kind_leaves_no_more_requests_unanswered_than_it_allows() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let asking = Asking::new(UnansweredRequests::AtMost(NonZeroUsize::MIN));
            let callers = [
                Asking::start(&asking, [(0, Turn::AtOnce), (1, Turn::AtOnce)]),
                Asking::start(&asking, [(2, Turn::AtOnce)]),
                Asking::start(&asking, [(3, Turn::AtOnce)]),
            ];
            let leave = CancellationToken::new();
            let leaving = nervix_primitives::task::spawn({
                let asking = Arc::clone(&asking);
                let leave = leave.clone();
                async move {
                    // Nothing lets this request go, so its caller gives the place back by leaving.
                    nervix_primitives::select! {
                        biased;
                        _ = leave.cancelled() => {}
                        _ = asking.ask(4, Turn::Held) => {
                            panic!("no request lets the peer answer this one");
                        }
                    }
                }
            });
            leave.cancel();

            for caller in callers {
                nervix_primitives::task::consume_budget().await;
                let outcomes = caller.await.assured("a caller does not panic");
                for outcome in outcomes {
                    outcome.assert_answered();
                }
            }
            leaving.await.assured("a caller that leaves does not panic");
            asking.ended().await;
        });
    });
}

/// A connection breaks while callers wait. Each of them is answered or learns that it may ask again,
/// and a request asked again travels on a stream of the next connection.
#[test]
fn shuttle_every_caller_learns_that_its_stream_broke_and_asks_again_on_another() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let asking = Asking::new(UnansweredRequests::AsManyAsAsked);
            let mut callers = Vec::new();
            for (number, turn) in [
                (0, Turn::AtOnce),
                (1, Turn::LettingOthersGo),
                (2, Turn::Held),
            ] {
                let asking = Arc::clone(&asking);
                callers.push(nervix_primitives::task::spawn(async move {
                    let mut answer = asking.ask(number, turn).await;
                    if let Err(failure) = &answer {
                        assert!(
                            matches!(
                                failure.downcast_ref::<TransportError>(),
                                Some(TransportError::JointStreamEnded)
                            ),
                            "only the broken stream fails a request: {failure:?}"
                        );
                        assert_eq!(
                            RetryEnd::after(failure),
                            None,
                            "a request whose stream broke may be asked again"
                        );
                        answer = asking.ask(number, turn).await;
                    }
                    Outcome { number, answer }.assert_answered();
                }));
            }
            asking.first.broken.cancel();
            for caller in callers {
                nervix_primitives::task::consume_budget().await;
                caller.await.assured("a caller does not panic");
            }
            asking.ended().await;
        });
    });
}

/// The transport stops while callers wait for answers the peer holds. Each of them is answered or
/// learns of the stop, a caller that only now hands its request over included, and every stream
/// ends.
#[test]
fn shuttle_a_transport_that_stops_ends_every_callers_wait() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let asking = Asking::new(UnansweredRequests::AsManyAsAsked);
            let callers = [
                Asking::start(&asking, [(0, Turn::Held)]),
                Asking::start(&asking, [(1, Turn::Held)]),
                Asking::start(&asking, [(2, Turn::AtOnce), (3, Turn::Held)]),
            ];
            asking.stopping.cancel();
            for caller in callers {
                nervix_primitives::task::consume_budget().await;
                let outcomes = caller.await.assured("a caller does not panic");
                for Outcome { number, answer } in outcomes {
                    match answer {
                        Ok(answer) => assert_eq!(answer, number),
                        Err(failure) => assert!(
                            matches!(failure.current_context(), RequestError::ShuttingDown { .. }),
                            "a stop is all that ends these waits: {failure:?}"
                        ),
                    }
                }
            }
            asking.ended().await;
        });
    });
}
