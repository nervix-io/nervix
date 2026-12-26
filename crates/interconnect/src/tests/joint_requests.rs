//! Requests that share one stream of their peer's connection.
//!
//! Layer: test harness.
//!
//! - **Owns.** That requests on one lane wait for their answers on one stream however many they
//!   are, that distinct request types on the same lane share that stream while another lane opens
//!   its own, that process-epoch fences fail locally without disturbing other callers, that
//!   answers nobody takes yet keep no room from the peer's other work, and what each caller learns
//!   when callers leave, a message cannot be encoded, the connection is replaced or the peer goes
//!   away.
//! - **Depends on.** Two bound production transports and their typed requests.
//! - **Must not know.** What a product request asks for or why its answer takes long.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use arch_into::ArchInto as _;
use nervix_primitives::{task::JoinHandle, time::timeout};

use super::*;

/// The bound of every wait in these tests, which only a failure reaches.
const WAIT: Duration = Duration::from_secs(30);

/// A request that travels on the joint stream of its kind.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
struct JointRequest {
    number: u64,
    /// How long its peer keeps it unanswered.
    answered: Answered,
    /// Bytes that only make the request, or its answer, larger.
    ballast: Vec<u8>,
}

#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
enum Answered {
    AtOnce,
    /// Only once the test releases every request held this way, with the request's own ballast.
    OnRelease,
    /// At once, with an answer that carries this many bytes.
    WithBytes(usize),
}

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct JointResponse {
    number: u64,
    ballast: Vec<u8>,
}

impl InterconnectRequest for JointRequest {
    type Response = JointResponse;

    const NAME: &'static str = "test_joint";
    const SUBQUOTA: RequestSubquota = RequestSubquota::StateClaim;
}

impl JointRequest {
    fn new(number: u64, answered: Answered) -> Self {
        Self {
            number,
            answered,
            ballast: Vec::new(),
        }
    }
}

/// A second request type on the same `StateClaim` lane as [`JointRequest`].
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
struct SiblingLaneRequest(JointRequest);

impl InterconnectRequest for SiblingLaneRequest {
    type Response = JointResponse;

    const NAME: &'static str = "test_joint_sibling";
    const SUBQUOTA: RequestSubquota = RequestSubquota::StateClaim;
}

/// A request type on a separate lane (`BranchClaim`).
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
struct SeparateLaneRequest(JointRequest);

impl InterconnectRequest for SeparateLaneRequest {
    type Response = JointResponse;

    const NAME: &'static str = "test_joint_separate";
    const SUBQUOTA: RequestSubquota = RequestSubquota::BranchClaim;
}

/// What the peer's handler does with the requests it is sent.
#[derive(Default)]
struct Handling {
    /// How many held requests reached the handler.
    held: AtomicUsize,
    /// How many requests ended in the handler without an answer.
    given_up: AtomicUsize,
    at_work: AtomicUsize,
    most_at_work: AtomicUsize,
}

impl Handling {
    async fn answer(
        handling: StdArc<Self>,
        mut released: watch::Receiver<bool>,
        request: JointRequest,
    ) -> JointResponse {
        let unfinished = Unfinished::begin(StdArc::clone(&handling));
        let ballast = match request.answered {
            Answered::AtOnce => Vec::new(),
            Answered::WithBytes(bytes) => vec![7; bytes],
            Answered::OnRelease => {
                handling.held.fetch_add(1, Ordering::AcqRel);
                released
                    .wait_for(|released| *released)
                    .await
                    .assured("the test keeps the release sender");
                request.ballast
            }
        };
        unfinished.finish();
        JointResponse {
            number: request.number,
            ballast,
        }
    }
}

/// One request the handler works on, which counts as given up when the handler is dropped before it
/// answered.
struct Unfinished {
    handling: StdArc<Handling>,
    answered: bool,
}

impl Unfinished {
    fn begin(handling: StdArc<Handling>) -> Self {
        let others = handling.at_work.fetch_add(1, Ordering::AcqRel);
        let at_work = others
            .checked_add(1)
            .assured("a test sends far fewer than 2^64 requests");
        handling.most_at_work.fetch_max(at_work, Ordering::AcqRel);
        Self {
            handling,
            answered: false,
        }
    }

    fn finish(mut self) {
        self.answered = true;
    }
}

impl Drop for Unfinished {
    fn drop(&mut self) {
        self.handling.at_work.fetch_sub(1, Ordering::AcqRel);
        if !self.answered {
            self.handling.given_up.fetch_add(1, Ordering::AcqRel);
        }
    }
}

/// A requester and the peer that holds its joint requests until the test releases them.
struct JointPeers {
    requester: Transport,
    holder: Transport,
    node: ClusterNodeName,
    fixture: ConnectedTransports,
    handling: StdArc<Handling>,
    release: watch::Sender<bool>,
}

impl JointPeers {
    async fn connect() -> Self {
        let fixture = connected_transports().await;
        let requester = fixture.transport_a.clone();
        let holder = fixture.transport_b.clone();
        let node = fixture.node_b.clone();
        let handling = StdArc::new(Handling::default());
        let (release, released) = watch::channel(false);
        holder
            .register_handler::<JointRequest, _, _>({
                let handling = StdArc::clone(&handling);
                let released = released.clone();
                move |_context, request| {
                    Handling::answer(StdArc::clone(&handling), released.clone(), request)
                }
            })
            .assured("the handler registers once");
        holder
            .register_handler::<SiblingLaneRequest, _, _>({
                let handling = StdArc::clone(&handling);
                let released = released.clone();
                move |_context, SiblingLaneRequest(request)| {
                    Handling::answer(StdArc::clone(&handling), released.clone(), request)
                }
            })
            .assured("the sibling handler registers once");
        holder
            .register_handler::<SeparateLaneRequest, _, _>({
                let handling = StdArc::clone(&handling);
                move |_context, SeparateLaneRequest(request)| {
                    Handling::answer(StdArc::clone(&handling), released.clone(), request)
                }
            })
            .assured("the separate-lane handler registers once");
        Self {
            requester,
            holder,
            node,
            fixture,
            handling,
            release,
        }
    }

    /// Sends a request on a task of its own.
    fn start<M>(&self, request: M) -> JoinHandle<Result<JointResponse, Report<RequestError>>>
    where
        M: InterconnectRequest<Response = JointResponse>,
    {
        let requester = self.requester.clone();
        let node = self.node.clone();
        nervix_primitives::task::spawn(async move { requester.request(&node, request).await })
    }

    /// Sends a request that its peer holds, and returns once the peer has it.
    async fn hold(&self, number: u64) -> JoinHandle<Result<JointResponse, Report<RequestError>>> {
        let reached = self.held();
        let request = self.start(JointRequest::new(number, Answered::OnRelease));
        eventually("the peer takes the request it holds", || {
            self.held() > reached
        })
        .await;
        request
    }

    /// How many held requests reached the peer's handler.
    fn held(&self) -> usize {
        self.handling.held.load(Ordering::Acquire)
    }

    /// How many requests ended at the peer without an answer.
    fn given_up(&self) -> usize {
        self.handling.given_up.load(Ordering::Acquire)
    }

    /// Sends a request that its peer answers at once.
    async fn ask(&self, number: u64) -> JointResponse {
        let asked = self
            .requester
            .request(&self.node, JointRequest::new(number, Answered::AtOnce));
        timeout(WAIT, asked)
            .await
            .assured("no unanswered request holds this one back")
            .assured("the peer answers it")
    }

    /// How many command streams the requester holds.
    fn leased_streams(&self) -> usize {
        self.requester.snapshot().leased_streams[PoolClass::Commands.index()]
    }

    /// Lets the peer answer everything it holds.
    fn release(&self) {
        self.release.send_replace(true);
    }

    async fn stop(self) {
        eventually(
            "no stream stays open once every request was answered",
            || self.leased_streams() == 0,
        )
        .await;
        self.requester
            .shutdown(crate::test_teardown_ceiling())
            .await;
        self.holder.shutdown(crate::test_teardown_ceiling()).await;
    }
}

/// Waits until `reached`, which the test's own requests bring about.
async fn eventually(expected: &str, reached: impl Fn() -> bool) {
    let waiting = async {
        while !reached() {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    };
    if timeout(WAIT, waiting).await.is_err() {
        panic!("{expected}");
    }
}

async fn finished(
    request: JoinHandle<Result<JointResponse, Report<RequestError>>>,
) -> Result<JointResponse, Report<RequestError>> {
    timeout(WAIT, request)
        .await
        .assured("the request ends within the test's bound")
        .assured("the requesting task does not panic")
}

fn answer_to(number: u64) -> JointResponse {
    JointResponse {
        number,
        ballast: Vec::new(),
    }
}

/// More requests than the connection has streams wait for their answers at the same time. All of them
/// hold one stream, and a request that comes last is answered before any of them.
#[nervix_primitives::test]
async fn any_number_of_unanswered_requests_share_one_stream_and_hold_no_later_one_back() {
    let peers = JointPeers::connect().await;
    let streams: u64 = peers
        .requester
        .stream_slots_per_connection(PoolClass::Commands)
        .arch_into();
    let unanswered = streams
        .checked_add(1)
        .assured("a connection has far fewer than 2^64 streams");
    let mut held = Vec::new();
    for number in 0..unanswered {
        held.push(peers.hold(number).await);
    }
    assert_eq!(
        peers.leased_streams(),
        1,
        "every unanswered request waits on the one stream"
    );

    assert_eq!(peers.ask(unanswered).await, answer_to(unanswered));
    assert!(
        held.iter().all(|request| !request.is_finished()),
        "the requests sent before it still wait"
    );

    peers.release();
    for (number, request) in (0..unanswered).zip(held) {
        let answer = finished(request).await.assured("the peer answers it");
        assert_eq!(answer, answer_to(number), "each caller gets its own answer");
    }
    assert_eq!(peers.given_up(), 0);
    peers.stop().await;
}

/// Distinct request types assigned to the same lane share one joint stream, while a request on a
/// different lane opens its own stream independently.
#[nervix_primitives::test]
async fn distinct_request_types_on_one_lane_share_a_stream_while_other_lanes_stay_separate() {
    let peers = JointPeers::connect().await;
    let first = peers.hold(1).await;
    let sibling = peers.start(SiblingLaneRequest(JointRequest::new(
        2,
        Answered::OnRelease,
    )));
    eventually(
        "the sibling request reaches the peer on the same lane",
        || peers.held() == 2,
    )
    .await;
    assert_eq!(
        peers.leased_streams(),
        1,
        "two distinct request types on the same lane share one stream"
    );

    let separate = peers.start(SeparateLaneRequest(JointRequest::new(
        3,
        Answered::OnRelease,
    )));
    eventually("the separate-lane request reaches the peer", || {
        peers.held() == 3
    })
    .await;
    assert_eq!(
        peers.leased_streams(),
        2,
        "a different lane opens a second independent stream"
    );

    peers.release();
    for (number, request) in [(1, first), (2, sibling), (3, separate)] {
        let answer = finished(request).await.assured("the peer answers it");
        assert_eq!(answer, answer_to(number));
    }
    peers.stop().await;
}

/// A process-epoch fence that disagrees with the connected peer fails its own caller locally with
/// `PeerRestarted` without disturbing other callers sharing the same joint stream.
#[nervix_primitives::test]
async fn a_mismatched_process_fence_fails_locally_without_disturbing_the_lane() {
    let peers = JointPeers::connect().await;
    let held = peers.hold(1).await;
    let current_epoch = peers
        .holder
        .next_coordination_identity()
        .assured("holder allocates a coordination identity")
        .process_epoch();
    let stale_epoch = current_epoch.wrapping_add(1);

    let refused = timeout(
        WAIT,
        peers.requester.request_to_process(
            &peers.node,
            stale_epoch,
            JointRequest::new(2, Answered::AtOnce),
        ),
    )
    .await
    .assured("a mismatched process fence resolves locally at once")
    .expect_err("a stale process epoch must fail with PeerProcessChanged");
    assert!(
        matches!(
            refused.current_context(),
            RequestError::PeerProcessChanged {
                expected,
                actual,
                ..
            } if *expected == stale_epoch && *actual == current_epoch
        ),
        "{refused:?}"
    );

    let matched = timeout(
        WAIT,
        peers.requester.request_to_process(
            &peers.node,
            current_epoch,
            JointRequest::new(3, Answered::AtOnce),
        ),
    )
    .await
    .assured("a matching process fence runs on the open lane")
    .assured("the peer answers a matching process epoch");
    assert_eq!(matched, answer_to(3));

    peers.release();
    let answer = finished(held)
        .await
        .assured("the held request still completes");
    assert_eq!(answer, answer_to(1));
    peers.stop().await;
}

/// A caller that stops waiting ends the work on its request at the peer, and only that work.
#[nervix_primitives::test]
async fn a_caller_that_leaves_ends_its_own_request_at_the_peer_and_no_other() {
    let peers = JointPeers::connect().await;
    let stays = peers.hold(1).await;
    let leaves = peers.hold(2).await;

    leaves.abort();
    eventually("the peer stops working on the withdrawn request", || {
        peers.given_up() == 1
    })
    .await;
    assert_eq!(peers.ask(3).await, answer_to(3));
    assert!(!stays.is_finished());
    assert_eq!(peers.leased_streams(), 1);

    peers.release();
    let answer = finished(stays).await.assured("the peer answers it");
    assert_eq!(answer, answer_to(1));
    assert_eq!(peers.given_up(), 1);
    peers.stop().await;
}

/// The last caller to leave takes the stream with it: the peer stops everything it still did for
/// the stream, and the next request opens another.
#[nervix_primitives::test]
async fn the_last_caller_to_leave_closes_the_stream() {
    let peers = JointPeers::connect().await;
    let first = peers.hold(1).await;
    let second = peers.hold(2).await;
    first.abort();
    second.abort();

    eventually("the peer stops working on both requests", || {
        peers.given_up() == 2
    })
    .await;
    eventually("the stream closes with its last caller", || {
        peers.leased_streams() == 0
    })
    .await;
    assert_eq!(peers.ask(3).await, answer_to(3));
    peers.stop().await;
}

/// A request too large to send, or whose answer is too large, fails for its own caller. The others
/// on the stream never notice.
#[nervix_primitives::test]
async fn a_message_that_cannot_be_encoded_fails_only_its_own_caller() {
    let peers = JointPeers::connect().await;
    let held = peers.hold(1).await;
    let limit = PoolClass::Commands.payload_limit(&peers.fixture.executor_a);
    let too_many: usize = limit
        .try_into()
        .assured("the class limit fits the address space");

    let too_large = JointRequest {
        number: 2,
        answered: Answered::AtOnce,
        ballast: vec![7; too_many],
    };
    let refused = timeout(WAIT, peers.requester.request(&peers.node, too_large))
        .await
        .assured("the request ends within the test's bound")
        .expect_err("a request above its class limit cannot be sent");
    assert!(
        matches!(
            refused.current_context(),
            RequestError::Encode {
                request: JointRequest::NAME
            }
        ),
        "{refused:?}"
    );

    let answered_too_large = JointRequest::new(3, Answered::WithBytes(too_many));
    let refused = timeout(
        WAIT,
        peers.requester.request(&peers.node, answered_too_large),
    )
    .await
    .assured("the request ends within the test's bound")
    .expect_err("an answer above its class limit cannot be sent");
    assert!(
        matches!(
            refused.current_context(),
            RequestError::RemoteRejected {
                failure: RemoteRequestFailure::ResponseEncode(_),
                ..
            }
        ),
        "{refused:?}"
    );

    assert_eq!(peers.ask(4).await, answer_to(4));
    peers.release();
    let answer = finished(held).await.assured("the peer answers it");
    assert_eq!(answer, answer_to(1));
    peers.stop().await;
}

/// An answer whose payload fits its class but whose frame does not still fails only its own caller,
/// who learns that the answer could not be encoded.
#[nervix_primitives::test]
async fn an_answer_too_large_for_its_frame_leaves_the_stream_open() {
    let peers = JointPeers::connect().await;
    let held = peers.hold(1).await;
    let limit = PoolClass::Commands.payload_limit(&peers.fixture.executor_b);
    let empty = rkyv::to_bytes::<rkyv::rancor::Error>(&answer_to(2))
        .assured("the answer serializes")
        .len();
    let largest_payload: usize = limit
        .try_into()
        .assured("the class limit fits the address space");
    let fits_the_class_only = largest_payload
        .checked_sub(empty)
        .assured("an empty answer is far below its class limit");

    let refused = timeout(
        WAIT,
        peers.requester.request(
            &peers.node,
            JointRequest::new(2, Answered::WithBytes(fits_the_class_only)),
        ),
    )
    .await
    .assured("the request ends within the test's bound")
    .expect_err("the frame around the largest payload exceeds the limit");
    assert!(
        matches!(
            refused.current_context(),
            RequestError::RemoteRejected {
                failure: RemoteRequestFailure::ResponseEncode(_),
                ..
            }
        ),
        "{refused:?}"
    );

    assert_eq!(peers.ask(3).await, answer_to(3));
    peers.release();
    let answer = finished(held).await.assured("the peer answers it");
    assert_eq!(answer, answer_to(1));
    peers.stop().await;
}

/// More answers than the peer's memory class has room for wait until the asking node reads again.
/// Whatever else at the peer needs that room gets it meanwhile, and every answer still arrives.
#[nervix_primitives::test]
async fn answers_that_wait_for_the_asking_node_keep_no_room_from_the_peers_other_work() {
    // Each answer is small enough to be encoded as its handler ends, so once every handler ended the
    // answers have taken all the room they take. Together they are twice as large as the free room.
    const ANSWERS: u64 = 128;
    const ANSWER_BYTES: usize = 16 * 1024;
    const FREE_ROOM: u64 = 1024 * 1024;
    let peers = JointPeers::connect().await;
    let ballast = |number: u64| vec![number.to_le_bytes()[0]; ANSWER_BYTES];
    let mut callers = Vec::new();
    for number in 0..ANSWERS {
        callers.push(peers.start(JointRequest {
            number,
            answered: Answered::OnRelease,
            ballast: ballast(number),
        }));
    }
    let answers: usize = ANSWERS.arch_into();
    eventually("the peer has every request", || peers.held() == answers).await;

    let executor = &peers.fixture.executor_b;
    let class = MemoryClass::Commands;
    let taken = executor
        .memory(class)
        .capacity_bytes
        .checked_sub(FREE_ROOM)
        .assured("the class has room for more than half of the answers");
    let _taken = timeout(WAIT, executor.reserve(class, taken))
        .await
        .assured("the peer's handlers hold no room while they wait")
        .assured("the class has this much room");
    let asking = &peers.fixture.executor_a;
    let unread = timeout(
        WAIT,
        asking.reserve(class, asking.memory(class).capacity_bytes),
    )
    .await
    .assured("the asking node holds no room while it waits for an answer")
    .assured("the class has this much room");

    peers.release();
    eventually("every handler has its answer", || {
        peers.handling.at_work.load(Ordering::Acquire) == 0
    })
    .await;
    let other_work = timeout(WAIT, executor.reserve(class, FREE_ROOM / 2))
        .await
        .assured("answers that wait keep no room from other work")
        .assured("the class has this much room");
    assert!(callers.iter().all(|caller| !caller.is_finished()));
    drop(other_work);

    drop(unread);
    for (number, caller) in (0..ANSWERS).zip(callers) {
        let answer = finished(caller).await.assured("the peer answered it");
        assert_eq!(
            answer,
            JointResponse {
                number,
                ballast: ballast(number),
            }
        );
    }
    peers.stop().await;
}

/// A node that replaces its credentials finishes what its old connections carry and sends every new
/// request on a new one, so a held request does not keep the next one from its answer.
#[nervix_primitives::test]
async fn requests_go_on_beside_the_ones_held_when_the_requester_replaced_its_credentials() {
    let peers = JointPeers::connect().await;
    let held = peers.hold(1).await;

    peers
        .requester
        .replace_tls(peers.fixture.reissued_tls_a())
        .await
        .assured("the requester's own identity is reissued");
    for number in 2..5 {
        assert_eq!(peers.ask(number).await, answer_to(number));
    }
    assert!(
        !held.is_finished(),
        "the replaced connection still carries the request it took"
    );

    peers.release();
    let answer = finished(held)
        .await
        .assured("the replaced connection finishes the request it carries");
    assert_eq!(answer, answer_to(1));
    peers.stop().await;
}

/// Every caller of a stream that breaks learns it, each in a report of its own that names what broke
/// the stream, and that its request may be sent again.
#[nervix_primitives::test]
async fn every_caller_learns_that_the_stream_broke_and_may_ask_again() {
    let peers = JointPeers::connect().await;
    let first = peers.hold(1).await;
    let second = peers.hold(2).await;

    // A peer that stops cuts what its connections still carry at the end of its own ceiling.
    let ceiling = ExchangeDeadline::OperationCeiling(Instant::now());
    peers.holder.shutdown(Some(ceiling)).await;

    for request in [first, second] {
        let failure = finished(request)
            .await
            .expect_err("a peer that is gone answers nothing");
        assert!(
            matches!(
                failure.current_context(),
                RequestError::Transport { request, .. } if *request == JointRequest::NAME
            ),
            "{failure:?}"
        );
        assert!(
            matches!(
                failure.downcast_ref::<TransportError>(),
                Some(TransportError::JointStreamEnded)
            ),
            "{failure:?}"
        );
        assert_eq!(
            RetryEnd::after(&failure),
            None,
            "the request may be sent again: {failure:?}"
        );
    }
    peers
        .requester
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A transport that stops ends every wait on its joint streams, however long their peers would
/// still take.
#[nervix_primitives::test]
async fn a_requester_that_stops_ends_its_waits_and_its_stream() {
    let peers = JointPeers::connect().await;
    let held = peers.hold(1).await;

    peers
        .requester
        .shutdown(crate::test_teardown_ceiling())
        .await;

    let failure = finished(held)
        .await
        .expect_err("a transport that stopped waits for no answer");
    assert!(
        matches!(
            failure.current_context(),
            RequestError::ShuttingDown { request, .. } if *request == JointRequest::NAME
        ),
        "{failure:?}"
    );
    eventually("the peer stops working on the request", || {
        peers.given_up() == 1
    })
    .await;
    peers.holder.shutdown(crate::test_teardown_ceiling()).await;
}
