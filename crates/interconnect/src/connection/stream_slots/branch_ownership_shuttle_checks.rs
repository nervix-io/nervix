//! The command streams branch ownership holds while it waits, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariant that two nodes answer every branch placement, activity report, key claim
//!   and forget although such exchanges hold every stream of their kind between them.
//! - **Depends on.** The production stream-slot partition with its release wakeups, the subquota
//!   and the stream each branch-ownership message declares, the production joint streams, and the
//!   interconnect Shuttle runner.
//! - **Must not know.** Connections, sockets, or how an owner decides about a branch.
//!
//! An exchange on a stream of its own holds the stream until it is answered, and the node that
//! answers may first need a stream of its own in the other direction. The checks run both directions
//! at once and leave each node one stream of every kind, so one waiting exchange holds all of its
//! kind, and no number of streams can stand in for the order in which the kinds wait for each other.
//! The claims on processors wait for each other without such an order, so they share one stream. The
//! forgets that only the end of a transition waits for share another one, which leaves one of them
//! unanswered at a time here. Two exchanges that waited for each other's stream would leave Shuttle
//! with no task to run, which it reports as a deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{marker::PhantomData, num::NonZeroUsize};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, DomainName, ModelKind, ModelName, NodeRef,
    PartitionEpochNumber, RemoteBranchKey, RemoteRuntimeField, RemoteRuntimeValue, Unit,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, Mutex, OwnedSemaphorePermit, mpsc},
    task::{JoinHandle, TaskTracker},
};
use shuttle::rand::{Rng as _, thread_rng};

use super::{
    COMMANDS_BRANCH_CLAIM_STREAMS, COMMANDS_BRANCH_PUBLICATION_STREAMS, COMMANDS_RESERVED_STREAMS,
    COMMANDS_STATE_CLAIM_STREAMS, StreamSlotQuotas,
};
use crate::{
    BranchClaimRequest, BranchOwnershipRequest, BranchPublicationRequest, BranchTablePageRequest,
    InterconnectRequest, PartitionCatalogKey, PartitionClaimOutcome, PartitionClaimSubject,
    PartitionReleaseTime, PartitionTransitionAnswer, PartitionTransitionRequest,
    PartitionTransitionResponse, PoolClass, ProcessorClaimRequest, ProcessorForgetRequest,
    RequestStream, RequestSubquota, TransportError, UnansweredRequests,
    connection::{
        joint::{
            JointCarrier, JointConnection, JointStreams, OpenedJointStream,
            modeled_stream::{ModeledPeer, ModeledReader, ModeledWriter, node},
        },
        stream_releases::StreamReleases,
    },
};

/// The exchanges of one kind each node starts at once: one takes the only stream of that kind, and
/// the other waits for it.
const EXCHANGES_PER_NODE: usize = 2;

/// How many results the relay between two processors in a row holds.
const RELAY_CAPACITY: usize = 1;

/// The moved keys each of two processors in a row claims from the other node. The second processor
/// waits with the result of one, the relay between them holds the result of another, and the branch
/// of the third waits for room there.
const MOVED_KEYS: usize = 3;

/// The kinds of requests that ask a processor's unit to give up keys. Each has a stream that all of
/// its requests share.
const PROCESSOR_KINDS: usize = 2;

/// The command streams one node opens to the other.
struct CommandStreams {
    slots: StreamSlotQuotas,
    releases: StreamReleases,
    /// The streams the check keeps taken, so that one of every kind is left.
    _taken: Vec<OwnedSemaphorePermit>,
}

impl CommandStreams {
    /// The streams of one connection with a single free stream of every kind.
    fn with_one_of_every_kind() -> Arc<Self> {
        Self::with_state_claims(1)
    }

    /// The streams of one connection with `state_claims` free streams for the claims on state, and a
    /// single one of every other kind. The peer accepts one shared stream, and the reserved kinds that
    /// have more keep the others taken.
    fn with_state_claims(state_claims: usize) -> Arc<Self> {
        let mut slots = StreamSlotQuotas::new(PoolClass::Commands);
        slots
            .negotiate(PoolClass::Commands, COMMANDS_RESERVED_STREAMS + 1)
            .assured("the limit holds every reserved stream and one shared stream");
        let mut taken = Vec::new();
        for (subquota, kept) in [
            (
                RequestSubquota::StateClaim,
                state_claims..COMMANDS_STATE_CLAIM_STREAMS,
            ),
            (
                RequestSubquota::BranchClaim,
                1..COMMANDS_BRANCH_CLAIM_STREAMS,
            ),
            (
                RequestSubquota::BranchPublication,
                1..COMMANDS_BRANCH_PUBLICATION_STREAMS,
            ),
        ] {
            for _ in kept {
                let slot = slots
                    .try_lease(subquota)
                    .assured("no exchange runs before the connection is ready");
                taken.push(slot);
            }
        }
        Arc::new(Self {
            slots,
            releases: StreamReleases::new(),
            _taken: taken,
        })
    }
}

/// One open stream, which reports its release as a stream lease of the transport does.
struct OpenStream {
    streams: Arc<CommandStreams>,
    subquota: RequestSubquota,
    slot: Option<OwnedSemaphorePermit>,
}

impl OpenStream {
    /// Opens the stream a request of type `M` holds until it is answered. Without a free one it
    /// waits, without a limit, for a stream of the request's own subquota to be released.
    async fn of<M: InterconnectRequest>(streams: &Arc<CommandStreams>) -> Self {
        loop {
            nervix_primitives::task::consume_budget().await;
            let released = streams
                .releases
                .of(PoolClass::Commands, M::SUBQUOTA)
                .notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if let Some(slot) = streams.slots.try_lease(M::SUBQUOTA) {
                return Self {
                    streams: Arc::clone(streams),
                    subquota: M::SUBQUOTA,
                    slot: Some(slot),
                };
            }
            released.await;
        }
    }
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        drop(self.slot.take());
        self.streams
            .releases
            .of(PoolClass::Commands, self.subquota)
            .notify_one();
    }
}

impl JointConnection for OpenStream {
    /// The one connection of a check is never replaced.
    fn takes_new_streams(&self) -> bool {
        true
    }

    fn stream_broke(&self, _failure: &TransportError) {}
}

/// Opens the stream that a node's requests of type `M` to the processors of the other node share.
struct ProcessorStream<M> {
    asking: ClusterNodeName,
    to_peer: Arc<CommandStreams>,
    peer: Arc<ModeledPeer>,
    carries: PhantomData<fn(M)>,
}

impl<M: InterconnectRequest> JointCarrier for ProcessorStream<M> {
    type Requests = ModeledWriter;
    type Answers = ModeledReader;
    type Connection = OpenStream;

    async fn open(self) -> Result<OpenedJointStream<Self>, Report<TransportError>> {
        let stream = OpenStream::of::<M>(&self.to_peer).await;
        let never_broken = CancellationToken::new();
        Ok(ModeledPeer::accept(
            &self.peer,
            self.asking,
            stream,
            never_broken,
        ))
    }
}

/// How many requests of a kind may wait on their stream here. The bound of a kind that has one is as
/// low as it can be, so one unanswered request holds back every other of its kind.
fn fewest(unanswered: UnansweredRequests) -> UnansweredRequests {
    match unanswered {
        UnansweredRequests::AsManyAsAsked => UnansweredRequests::AsManyAsAsked,
        UnansweredRequests::AtMost(_) => UnansweredRequests::AtMost(NonZeroUsize::MIN),
    }
}

/// How many steps an owner or a processor has completed.
#[derive(Debug, Default)]
struct Completed(usize);

impl Completed {
    fn one_more(&mut self) {
        self.0 = self
            .0
            .checked_add(1)
            .assured("a check completes a handful of steps");
    }
}

/// The two processors in a row a claim can concern.
#[derive(Debug, Clone, Copy)]
enum Processor {
    First,
    /// The one that reads the first one's results.
    Next,
}

impl Processor {
    fn entity(self) -> NodeRef {
        let (kind, name) = match self {
            Self::First => (ModelKind::WindowProcessor, "totals"),
            Self::Next => (ModelKind::Deduplicator, "first_totals"),
        };
        let name = ModelName::parse(name).assured("the test names follow the public grammar");
        NodeRef::new(kind, name)
    }

    /// The processor whose unit `step` asks.
    fn asked_by(step: &PartitionTransitionRequest) -> Self {
        if step.subject().entity == Self::First.entity() {
            Self::First
        } else {
            Self::Next
        }
    }

    /// Asks a unit of this processor to release a key once the key's branch finished its work.
    fn release(self) -> PartitionTransitionRequest {
        PartitionTransitionRequest::Release {
            subject: self.subject(),
            key: Self::moved_key(),
            time: PartitionReleaseTime::WorkFinished,
        }
    }

    /// Asks a unit of this processor to forget a key that the other node has taken over.
    fn forget(self) -> PartitionTransitionRequest {
        let key = PartitionCatalogKey {
            fingerprint: BranchKeyFingerprint::new([7; 32]),
            key: Self::moved_key(),
        };
        PartitionTransitionRequest::Forget {
            subject: self.subject(),
            keys: vec![key],
        }
    }

    fn subject(self) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: DomainName::parse("shop").assured("the test names follow the public grammar"),
            entity: self.entity(),
            epoch: PartitionEpochNumber::FIRST,
            holder: Unit::partition(1),
            claimant: Unit::partition(5),
        }
    }

    fn moved_key() -> RemoteBranchKey {
        let tenant = RemoteRuntimeField {
            name: "tenant".to_owned(),
            value: RemoteRuntimeValue::String("acme".to_owned()),
        };
        RemoteBranchKey::parametrized(vec![tenant].into_boxed_slice(), None)
    }
}

/// The units of one node's two processors. Each runs one batch or takes one step of a claim at a time.
struct Processors {
    first: Mutex<Completed>,
    next: Mutex<Completed>,
    /// The relay the last result of each branch the first one releases goes to, if its branches
    /// have one. It feeds the next processor on the node a check names.
    last_results: Option<mpsc::Sender<LastResult>>,
}

impl Processors {
    /// Has `peer` answer the requests of type `M`, whose step `step_of` takes out.
    fn answer_at<M>(
        processors: &Arc<Self>,
        peer: &ModeledPeer,
        step_of: fn(M) -> PartitionTransitionRequest,
    ) where
        M: InterconnectRequest<Response = PartitionTransitionResponse>,
    {
        let processors = Arc::clone(processors);
        peer.requests
            .register::<M, _, _>(move |_context, request| {
                let processors = Arc::clone(&processors);
                async move { processors.take(step_of(request)).await }
            })
            .assured("each handler registers once");
    }

    /// Takes one step of a claim in the unit it asks. A branch that still has a result to pass on is
    /// released only once the relay has room for it, and whatever the unit is asked meanwhile waits.
    async fn take(&self, step: PartitionTransitionRequest) -> PartitionTransitionResponse {
        let processor = Processor::asked_by(&step);
        let mut unit = match processor {
            Processor::First => self.first.lock().await,
            Processor::Next => self.next.lock().await,
        };
        let answer = match step {
            PartitionTransitionRequest::Release { .. } => {
                if let (Processor::First, Some(relay)) = (processor, &self.last_results) {
                    relay
                        .send(LastResult)
                        .await
                        .assured("the next processor reads its relay until every branch has ended");
                }
                PartitionTransitionAnswer::Claim(PartitionClaimOutcome::NotHeld)
            }
            PartitionTransitionRequest::Forget { .. } => PartitionTransitionAnswer::Forgotten,
            PartitionTransitionRequest::Locate { .. }
            | PartitionTransitionRequest::CatalogShard { .. } => {
                panic!("the checks ask processors only for releases and forgets")
            }
        };
        unit.one_more();
        PartitionTransitionResponse { result: Ok(answer) }
    }
}

/// One of the two nodes. Each lock is held through one step of its owner, as in the runtime.
struct Node {
    name: ClusterNodeName,
    /// The command streams this node opens to the other.
    to_peer: Arc<CommandStreams>,
    /// The streams its requests to the other node's processors share.
    processor_requests: JointStreams,
    /// The asking ends of those streams.
    claiming: TaskTracker,
    /// What answers the other node's requests to this node's processors.
    answering: Arc<ModeledPeer>,
    processors: Arc<Processors>,
    /// The turn of this node's partition to claim keys from the other one. Whoever has it waits for
    /// the other partition's owner, and leaves this partition's own free meanwhile.
    claims: Mutex<()>,
    /// The owner of this node's partition, which the other node's records are placed in. It counts
    /// what it decided, for a placement or for a step of the other partition's claim.
    owner: Mutex<Completed>,
}

impl Node {
    fn new(name: &str, last_results: Option<mpsc::Sender<LastResult>>) -> Arc<Self> {
        Self::over(CommandStreams::with_one_of_every_kind(), name, last_results)
    }

    /// A node that opens its commands to the other one on `to_peer`.
    fn over(
        to_peer: Arc<CommandStreams>,
        name: &str,
        last_results: Option<mpsc::Sender<LastResult>>,
    ) -> Arc<Self> {
        let processors = Arc::new(Processors {
            first: Mutex::new(Completed::default()),
            next: Mutex::new(Completed::default()),
            last_results,
        });
        let answering = Arc::new(ModeledPeer::new(PartitionTransitionRequest::CLASS));
        Processors::answer_at(&processors, &answering, |ProcessorClaimRequest(step)| step);
        Processors::answer_at(&processors, &answering, |ProcessorForgetRequest(step)| step);
        let claiming = TaskTracker::new();
        Arc::new(Self {
            name: node(name),
            to_peer,
            processor_requests: JointStreams::new(
                Executor::default(),
                claiming.clone(),
                CancellationToken::new(),
            ),
            claiming,
            answering,
            processors,
            claims: Mutex::new(()),
            owner: Mutex::new(Completed::default()),
        })
    }

    /// Opens the stream of its own that a request of type `M` to the other node travels on.
    async fn open<M: InterconnectRequest>(&self) -> OpenStream {
        OpenStream::of::<M>(&self.to_peer).await
    }

    /// An owner on this node tells `follower` what it decided: the change alone, or its complete
    /// table, whose pages the follower fetches before it answers.
    async fn publish_to(&self, follower: &Node) {
        let _publication = self.open::<BranchPublicationRequest>().await;
        if thread_rng().gen_bool(0.5) {
            let _page = follower.open::<BranchTablePageRequest>().await;
        }
    }

    /// The owner on this node decides about one key, and tells `follower` before it answers.
    async fn decide(&self, follower: &Node) {
        let mut owner = self.owner.lock().await;
        self.publish_to(follower).await;
        owner.one_more();
    }

    /// This node's partition asks the one on `holding` for one step of a claim.
    async fn claim_step_from(&self, holding: &Node) {
        let _claim = self.open::<BranchClaimRequest>().await;
        holding.decide(self).await;
    }

    /// Asks the owner on `owning` for the branch of a new key. A partition whose count changed takes
    /// its turn, and claims the key from the partition that held it, here the one on this node,
    /// which may be claiming another key from it. That partition releases the key, and forgets it
    /// once the claimant has it.
    async fn place_at(&self, owning: &Node, key: NewKey) {
        let _placement = self.open::<BranchOwnershipRequest>().await;
        match key {
            NewKey::NeverSeen => owning.decide(self).await,
            NewKey::HeldElsewhere => {
                let _turn = owning.claims.lock().await;
                owning.claim_step_from(self).await;
                owning.decide(self).await;
                owning.claim_step_from(self).await;
            }
        }
    }

    /// Runs one batch of this node's processor, which reports the branch's activity to its owner
    /// on `owning` before it goes on to anything else.
    async fn run_batch(&self, owning: &Node) {
        let mut processor = self.processors.first.lock().await;
        let _report = self.open::<BranchOwnershipRequest>().await;
        let mut owner = owning.owner.lock().await;
        owner.one_more();
        processor.one_more();
    }

    /// Asks a processor's unit on `holding` for `step`, in the request that `request` makes of it and
    /// over the stream the transport gives a request of its kind.
    async fn ask_processor<M>(
        &self,
        holding: &Node,
        request: fn(PartitionTransitionRequest) -> M,
        step: PartitionTransitionRequest,
    ) where
        M: InterconnectRequest<Response = PartitionTransitionResponse>,
    {
        let answer = match M::STREAM {
            RequestStream::Own => {
                let _request = self.open::<M>().await;
                holding.processors.take(step).await
            }
            RequestStream::Joint(unanswered) => {
                let carrier = || ProcessorStream::<M> {
                    asking: self.name.clone(),
                    to_peer: Arc::clone(&self.to_peer),
                    peer: Arc::clone(&holding.answering),
                    carries: PhantomData,
                };
                self.processor_requests
                    .ask(&holding.name, request(step), fewest(unanswered), carrier)
                    .await
                    .assured("the nodes stay connected until every request was answered")
            }
        };
        assert!(answer.result.is_ok(), "the unit takes every step");
    }

    /// Claims the state of a moved key from a processor's unit on `holding`.
    async fn claim_state_from(&self, holding: &Node, processor: Processor) {
        self.ask_processor(holding, ProcessorClaimRequest, processor.release())
            .await;
    }

    /// Moves a key of the first processor here from its unit on `holding`. Only the end of the
    /// transition waits for the forget that follows the claim.
    async fn take_key_of_first_from(&self, holding: &Node) {
        self.claim_state_from(holding, Processor::First).await;
        self.ask_processor(holding, ProcessorForgetRequest, Processor::First.forget())
            .await;
    }

    /// Moves a key of the next processor here from its unit on `holding`, which keeps an older record
    /// of the key waiting until it was asked to forget it.
    async fn take_demanded_key_of_next_from(&self, holding: &Node) {
        self.claim_state_from(holding, Processor::Next).await;
        self.ask_processor(holding, ProcessorClaimRequest, Processor::Next.forget())
            .await;
    }

    /// Runs the next processor on this node until `relay` carried a result of each moved key. The
    /// key of every result has moved here too, so it claims the key's state from its own unit on
    /// `holding`, and takes no further result meanwhile.
    async fn run_next_processor(&self, holding: &Node, mut relay: mpsc::Receiver<LastResult>) {
        for _ in 0..MOVED_KEYS {
            nervix_primitives::task::consume_budget().await;
            let LastResult = relay
                .recv()
                .await
                .assured("the first processor's unit lives as long as the check");
            self.claim_state_from(holding, Processor::Next).await;
        }
    }

    /// Runs the next processor's former unit on this node until `relay` carried an older record of
    /// each moved key. The key belongs to the unit on `claiming`, so this one keeps the record back
    /// until that unit has taken the key over, and takes no further record meanwhile.
    async fn run_former_unit_of_next(
        &self,
        claiming: &Node,
        mut relay: mpsc::Receiver<LastResult>,
    ) {
        for _ in 0..MOVED_KEYS {
            nervix_primitives::task::consume_budget().await;
            let LastResult = relay
                .recv()
                .await
                .assured("the first processor's unit lives as long as the check");
            claiming.take_demanded_key_of_next_from(self).await;
        }
    }

    /// Waits until the streams of this node's claims have ended, once it claims nothing more.
    async fn ended_its_claims(&self) {
        self.claiming.close();
        self.claiming.wait().await;
    }
}

/// The last result of a branch that ends because its key moved.
struct LastResult;

/// Where the key of a record lay when its entry point asks for a branch.
#[derive(Debug, Clone, Copy)]
enum NewKey {
    NeverSeen,
    HeldElsewhere,
}

impl NewKey {
    /// What each owner decides when both nodes place one such key with each other: the placement,
    /// and the release and the forget of the key it held for the other partition.
    const fn decisions_of_each_owner(self) -> usize {
        match self {
            Self::NeverSeen => 1,
            Self::HeldElsewhere => 3,
        }
    }
}

/// The two nodes of one check and the exchanges running between them.
struct TwoNodes {
    first: Arc<Node>,
    second: Arc<Node>,
    running: Vec<JoinHandle<()>>,
}

impl TwoNodes {
    fn new() -> Self {
        Self {
            first: Node::new("node-a", None),
            second: Node::new("node-b", None),
            running: Vec::new(),
        }
    }

    /// Starts `exchange` between the nodes in both directions, `EXCHANGES_PER_NODE` times in each.
    fn start_both_ways<Exchange, Running>(&mut self, exchange: Exchange)
    where
        Exchange: Fn(Arc<Node>, Arc<Node>) -> Running,
        Running: Future<Output = ()> + Send + 'static,
    {
        for _ in 0..EXCHANGES_PER_NODE {
            self.running.push(nervix_primitives::task::spawn(exchange(
                Arc::clone(&self.first),
                Arc::clone(&self.second),
            )));
            self.running.push(nervix_primitives::task::spawn(exchange(
                Arc::clone(&self.second),
                Arc::clone(&self.first),
            )));
        }
    }

    /// Starts the move of the keys of two processors in a row from `holding` to `claiming`. `relay`
    /// carries the last results of the first one's branches to the next one's unit on `holding`.
    fn start_moves_past_older_records(
        &mut self,
        claiming: &Arc<Node>,
        holding: &Arc<Node>,
        relay: mpsc::Receiver<LastResult>,
    ) {
        for _ in 0..MOVED_KEYS {
            let claiming = Arc::clone(claiming);
            let holding = Arc::clone(holding);
            self.running
                .push(nervix_primitives::task::spawn(async move {
                    claiming.take_key_of_first_from(&holding).await;
                }));
        }
        let claiming = Arc::clone(claiming);
        let holding = Arc::clone(holding);
        self.running
            .push(nervix_primitives::task::spawn(async move {
                holding.run_former_unit_of_next(&claiming, relay).await;
            }));
    }

    /// Waits until every started exchange was answered, which no exchange reaches if two of them
    /// wait for each other, and until the streams the exchanges shared have ended.
    async fn answered(&mut self) {
        for exchange in self.running.drain(..) {
            nervix_primitives::task::consume_budget().await;
            exchange
                .await
                .assured("an exchange panics only on a violated invariant, which fails the check");
        }
        for node in [&self.first, &self.second] {
            nervix_primitives::task::consume_budget().await;
            node.ended_its_claims().await;
            node.answering.answered_every_stream().await;
        }
    }
}

/// Both nodes place new keys with each other's owner at once, and the placements hold every shared
/// command stream in both directions. Each owner still tells the other node what it decided, and
/// answers the claims of the other partition while its own partition claims from that one, so every
/// placement is answered.
fn two_owners_publish_while_placements_hold_every_shared_stream(key: NewKey) {
    shuttle::future::block_on(async move {
        let mut nodes = TwoNodes::new();
        nodes.start_both_ways(move |asking, owning| async move {
            asking.place_at(&owning, key).await;
        });
        nodes.answered().await;
        for node in [&nodes.first, &nodes.second] {
            nervix_primitives::task::consume_budget().await;
            assert_eq!(
                node.owner.lock().await.0,
                EXCHANGES_PER_NODE * key.decisions_of_each_owner(),
                "the owner answers every placement and every claim the other node asked for"
            );
        }
    });
}

#[test]
fn shuttle_two_owners_publish_to_each_other_while_placements_hold_every_shared_stream() {
    check_random_and_pct(|| {
        two_owners_publish_while_placements_hold_every_shared_stream(NewKey::NeverSeen);
    });
}

#[test]
fn shuttle_two_owners_claim_keys_from_each_other_while_placements_hold_every_shared_stream() {
    check_random_and_pct(|| {
        two_owners_publish_while_placements_hold_every_shared_stream(NewKey::HeldElsewhere);
    });
}

/// Processors on both nodes claim moved keys from each other while each runs batches whose activity
/// it reports to an owner on the other node, and new keys wait for the same owners. A claim on a
/// processor waits for its report, and the report for an owner that tells its followers. A new key
/// waits for a claim on the other partition, whose owner tells its followers too. So every kind of
/// exchange waits only for those below it, down to a table page.
#[test]
fn shuttle_two_processors_claim_keys_from_each_other_while_they_report_activity() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let mut nodes = TwoNodes::new();
            nodes.start_both_ways(|running, owning| async move {
                running.run_batch(&owning).await;
            });
            nodes.start_both_ways(|claiming, holding| async move {
                claiming.claim_state_from(&holding, Processor::First).await;
            });
            nodes.start_both_ways(|asking, owning| async move {
                asking.place_at(&owning, NewKey::HeldElsewhere).await;
            });
            nodes.answered().await;
            for node in [&nodes.first, &nodes.second] {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(
                    node.processors.first.lock().await.0,
                    EXCHANGES_PER_NODE + EXCHANGES_PER_NODE,
                    "the processor runs every batch and answers every claim"
                );
            }
        });
    });
}

/// Two processors in a row claim the state of their moved keys from the other node, in both
/// directions at once. The first one's claims are answered only once the relay between the two has
/// room, and the second one makes room only once a claim of its own was answered.
#[test]
fn shuttle_two_processors_in_a_row_claim_their_moved_keys_at_the_same_time() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let (results_of_first, relay_of_second) = mpsc::channel(RELAY_CAPACITY);
            let (results_of_second, relay_of_first) = mpsc::channel(RELAY_CAPACITY);
            let mut nodes = TwoNodes {
                first: Node::new("node-a", Some(results_of_first)),
                second: Node::new("node-b", Some(results_of_second)),
                running: Vec::new(),
            };
            let directions = [
                (&nodes.first, &nodes.second, relay_of_first),
                (&nodes.second, &nodes.first, relay_of_second),
            ];
            for (claiming, holding, relay) in directions {
                for _ in 0..MOVED_KEYS {
                    let claiming = Arc::clone(claiming);
                    let holding = Arc::clone(holding);
                    nodes
                        .running
                        .push(nervix_primitives::task::spawn(async move {
                            claiming.claim_state_from(&holding, Processor::First).await;
                        }));
                }
                let claiming = Arc::clone(claiming);
                let holding = Arc::clone(holding);
                nodes
                    .running
                    .push(nervix_primitives::task::spawn(async move {
                        claiming.run_next_processor(&holding, relay).await;
                    }));
            }
            nodes.answered().await;
            for node in [&nodes.first, &nodes.second] {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(
                    node.processors.first.lock().await.0,
                    MOVED_KEYS,
                    "the first processor hands over every moved key"
                );
                assert_eq!(
                    node.processors.next.lock().await.0,
                    MOVED_KEYS,
                    "the next processor hands over the key of every result it is sent"
                );
            }
        });
    });
}

/// Two processors in a row hand their moved keys over to the other node, in both directions at once,
/// while older records of these keys still arrive. The last result of each branch the first one
/// releases is such a record. The next one's unit beside it still holds the record's key for the
/// other node, so it keeps the record back until it was asked to forget the key, and makes no room in
/// the relay before. A release of the first processor waits for that room, and a forget can wait
/// behind the release. So the forget that lets a record go waits behind no forget of that kind.
#[test]
fn shuttle_a_forget_that_older_records_wait_for_passes_the_ones_that_wait_behind_a_release() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let (results_of_first, relay_of_first) = mpsc::channel(RELAY_CAPACITY);
            let (results_of_second, relay_of_second) = mpsc::channel(RELAY_CAPACITY);
            let streams = || CommandStreams::with_state_claims(PROCESSOR_KINDS);
            let first = Node::over(streams(), "node-a", Some(results_of_first));
            let second = Node::over(streams(), "node-b", Some(results_of_second));
            let mut nodes = TwoNodes {
                first: Arc::clone(&first),
                second: Arc::clone(&second),
                running: Vec::new(),
            };
            nodes.start_moves_past_older_records(&second, &first, relay_of_first);
            nodes.start_moves_past_older_records(&first, &second, relay_of_second);
            nodes.answered().await;
            for node in [&first, &second] {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(
                    node.processors.first.lock().await.0,
                    MOVED_KEYS + MOVED_KEYS,
                    "the first processor releases and forgets every moved key"
                );
                assert_eq!(
                    node.processors.next.lock().await.0,
                    MOVED_KEYS + MOVED_KEYS,
                    "the next processor releases and forgets the key of every record it kept back"
                );
            }
        });
    });
}
