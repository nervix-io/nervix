//! The command streams branch ownership holds while it waits, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariant that two nodes answer every branch placement, activity report and key
//!   claim although such exchanges hold every stream of their kind between them.
//! - **Depends on.** The production stream-slot partition with its release wakeups, the subquota
//!   each branch-ownership message declares, and the interconnect Shuttle runner.
//! - **Must not know.** Connections, sockets, or how an owner decides about a branch.
//!
//! An exchange holds its stream until it is answered, and the node that answers may first need a
//! stream of its own in the other direction. The checks run both directions at once and leave each
//! node one stream of every kind, so one waiting exchange holds all of its kind, and no number of
//! streams can stand in for the order in which the kinds wait for each other. Two exchanges that
//! waited for each other's stream would leave Shuttle with no task to run, which it reports as a
//! deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::sync::{Arc, Mutex, OwnedSemaphorePermit};
use shuttle::rand::{Rng as _, thread_rng};

use super::{
    COMMANDS_BRANCH_CLAIM_STREAMS, COMMANDS_BRANCH_PUBLICATION_STREAMS, COMMANDS_RESERVED_STREAMS,
    COMMANDS_STATE_CLAIM_STREAMS, StreamSlotQuotas,
};
use crate::{
    BranchClaimRequest, BranchOwnershipRequest, BranchPublicationRequest, BranchTablePageRequest,
    InterconnectRequest, PoolClass, RequestSubquota, StateClaimRequest,
    connection::stream_releases::StreamReleases,
};

/// The exchanges of one kind each node starts at once: one takes the only stream of that kind, and
/// the other waits for it.
const EXCHANGES_PER_NODE: usize = 2;

/// The command streams one node opens to the other.
struct CommandStreams {
    slots: StreamSlotQuotas,
    releases: StreamReleases,
    /// The streams the check keeps taken, so that one of every kind is left.
    _taken: Vec<OwnedSemaphorePermit>,
}

impl CommandStreams {
    /// The streams of one connection with a single free stream of every kind. The peer accepts one
    /// shared stream, and the reserved kinds that have more than one keep the others taken.
    fn with_one_of_every_kind() -> Self {
        let mut slots = StreamSlotQuotas::new(PoolClass::Commands);
        slots
            .negotiate(PoolClass::Commands, COMMANDS_RESERVED_STREAMS + 1)
            .assured("the limit holds every reserved stream and one shared stream");
        let mut taken = Vec::new();
        for (subquota, reserved) in [
            (RequestSubquota::StateClaim, COMMANDS_STATE_CLAIM_STREAMS),
            (RequestSubquota::BranchClaim, COMMANDS_BRANCH_CLAIM_STREAMS),
            (
                RequestSubquota::BranchPublication,
                COMMANDS_BRANCH_PUBLICATION_STREAMS,
            ),
        ] {
            for _ in 1..reserved {
                let slot = slots
                    .try_lease(subquota)
                    .assured("no exchange runs before the connection is ready");
                taken.push(slot);
            }
        }
        Self {
            slots,
            releases: StreamReleases::new(),
            _taken: taken,
        }
    }

    /// Opens the stream a request of type `M` holds until it is answered. Without a free one it
    /// waits, without a limit, for a stream of the request's own subquota to be released.
    async fn open<M: InterconnectRequest>(&self) -> OpenStream<'_> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let released = self
                .releases
                .of(PoolClass::Commands, M::SUBQUOTA)
                .notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if let Some(slot) = self.slots.try_lease(M::SUBQUOTA) {
                return OpenStream {
                    streams: self,
                    subquota: M::SUBQUOTA,
                    slot: Some(slot),
                };
            }
            released.await;
        }
    }
}

/// One open stream, which reports its release as a stream lease of the transport does.
struct OpenStream<'streams> {
    streams: &'streams CommandStreams,
    subquota: RequestSubquota,
    slot: Option<OwnedSemaphorePermit>,
}

impl Drop for OpenStream<'_> {
    fn drop(&mut self) {
        drop(self.slot.take());
        self.streams
            .releases
            .of(PoolClass::Commands, self.subquota)
            .notify_one();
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

/// One of the two nodes. Each lock is held through one step of its owner, as in the runtime.
struct Node {
    /// The command streams this node opens to the other.
    to_peer: CommandStreams,
    /// The turn of this node's partition to claim keys from the other one. Whoever has it waits for
    /// the other partition's owner, and leaves this partition's own free meanwhile.
    claims: Mutex<()>,
    /// The owner of this node's partition, which the other node's records are placed in. It counts
    /// what it decided, for a placement or for a step of the other partition's claim.
    owner: Mutex<Completed>,
    /// A processor unit, which runs one batch or answers one claim at a time.
    processor: Mutex<Completed>,
}

impl Node {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            to_peer: CommandStreams::with_one_of_every_kind(),
            claims: Mutex::new(()),
            owner: Mutex::new(Completed::default()),
            processor: Mutex::new(Completed::default()),
        })
    }

    /// An owner on this node tells `follower` what it decided: the change alone, or its complete
    /// table, whose pages the follower fetches before it answers.
    async fn publish_to(&self, follower: &Node) {
        let _publication = self.to_peer.open::<BranchPublicationRequest>().await;
        if thread_rng().gen_bool(0.5) {
            let _page = follower.to_peer.open::<BranchTablePageRequest>().await;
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
        let _claim = self.to_peer.open::<BranchClaimRequest>().await;
        holding.decide(self).await;
    }

    /// Asks the owner on `owning` for the branch of a new key. A partition whose count changed takes
    /// its turn, and claims the key from the partition that held it, here the one on this node,
    /// which may be claiming another key from it. That partition releases the key, and forgets it
    /// once the claimant has it.
    async fn place_at(&self, owning: &Node, key: NewKey) {
        let _placement = self.to_peer.open::<BranchOwnershipRequest>().await;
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
        let mut processor = self.processor.lock().await;
        let _report = self.to_peer.open::<BranchOwnershipRequest>().await;
        let mut owner = owning.owner.lock().await;
        owner.one_more();
        processor.one_more();
    }

    /// Claims the state of a moved key from the processor unit on `holding`.
    async fn claim_state_from(&self, holding: &Node) {
        let _claim = self.to_peer.open::<StateClaimRequest>().await;
        holding.processor.lock().await.one_more();
    }
}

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
    running: Vec<nervix_primitives::task::JoinHandle<()>>,
}

impl TwoNodes {
    fn new() -> Self {
        Self {
            first: Node::new(),
            second: Node::new(),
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

    /// Waits until every started exchange was answered, which no exchange reaches if two of them
    /// wait for each other.
    async fn answered(&mut self) {
        for exchange in self.running.drain(..) {
            nervix_primitives::task::consume_budget().await;
            exchange
                .await
                .assured("an exchange panics only on a violated invariant, which fails the check");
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
                claiming.claim_state_from(&holding).await;
            });
            nodes.start_both_ways(|asking, owning| async move {
                asking.place_at(&owning, NewKey::HeldElsewhere).await;
            });
            nodes.answered().await;
            for node in [&nodes.first, &nodes.second] {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(
                    node.processor.lock().await.0,
                    EXCHANGES_PER_NODE + EXCHANGES_PER_NODE,
                    "the processor runs every batch and answers every claim"
                );
            }
        });
    });
}
