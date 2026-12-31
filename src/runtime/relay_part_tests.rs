//! What a branch's part of a relay does with the batches that have to leave this node.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The way a branch's senders share to the relay's owner, the order in which the batches of
//!   a branch and of its lifetimes reach a reader elsewhere, where they go when that reader moves,
//!   what still goes there when the relay stops, and who answers for them when it is gone or the
//!   relay ends.
//! - **Depends on.** The production relay part, unit and routes, and the shared one-row batches.
//! - **Must not know.** Sockets, encoding, the gates a sender passed, or who decides that a branch
//!   exists.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;

use super::*;
use crate::{
    runtime::{
        relay_boundary::RelayBoundaryFanout,
        relay_held_messages::RelayHeldMessages,
        relay_unit::{ReadersElsewhere, UnplacedReaders},
    },
    runtime_ack::{AckCompletion, AckOutcome},
};

/// The one unit of an undivided relay whose parts have `places` places each.
pub(super) fn undivided_unit(places: usize) -> Arc<RelayUnit> {
    RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(places)).unit(Unit::SINGLE)
}

/// The part of `unit` that belongs to the lifetime `incarnation` of the branch `tenant`.
pub(super) fn part_of(
    unit: &Arc<RelayUnit>,
    tenant: &str,
    incarnation: u64,
    earlier: Option<RelayPart>,
) -> RelayPart {
    let key = string_branch_key("tenant", tenant).expect("one string field forms a key");
    RelayPart::of_branch(
        unit.clone(),
        PartBranch {
            fingerprint: key.fingerprint(),
            key,
            incarnation,
        },
        BranchStanding::Held,
        earlier,
    )
}

/// Lets the graph node `audit` read `unit` on the cluster node `node`, and gives back the ways that
/// lost it.
pub(super) fn read_on(unit: &RelayUnit, node: &str, mode: AckMode) -> Vec<Arc<RemoteRoute>> {
    let mut elsewhere = ReadersElsewhere::default();
    elsewhere
        .by_node
        .entry(named(node))
        .or_default()
        .insert(test_reader("audit"), mode);
    unit.replace_remote_readers(elsewhere)
}

/// What a part was given, and what its source can wait for.
pub(super) struct Stored {
    pub(super) source: AckCompletion,
    /// The destinations for which the part asked for a run.
    pub(super) runs: Vec<ForwardTarget>,
}

/// Puts one record of `tenant` that carries `value` into `part`, which has a free place, as the
/// owner of the relay does for a batch that the sessions of `subscribers` read too.
pub(super) fn store_for(
    part: &RelayPart,
    tenant: &str,
    value: i64,
    subscribers: &[ClusterNodeName],
) -> Stored {
    let TryTake::Reserved(turn) = part.try_take_turn() else {
        panic!("the part has a free place for {value}");
    };
    store_from(turn, part, tenant, value, subscribers)
        .expect("the relay goes on, and a producer without a lifetime does not leave")
}

/// Does what [`store_for`] does for a sender that has its turn already, unless the relay ended
/// since.
pub(super) fn store_from(
    turn: Reserved,
    part: &RelayPart,
    tenant: &str,
    value: i64,
    subscribers: &[ClusterNodeName],
) -> Result<Stored, NotEntered> {
    let (acks, source) = AckSet::root();
    let batch = valued_batch(string_branch_key("tenant", tenant), value, acks);
    let held_messages = part.unit().relay().held_messages();
    let hold =
        RelayHeldMessages::admit_local(held_messages, batch.message_count(), batch.held_bytes())
            .expect("no drop discarded the relay's messages");
    let transit = Arc::new(RelayTransitStay::begin(part.unit().transit().clone()));
    let runs = part.publish(
        turn,
        &batch,
        hold,
        transit,
        Sender::Producer(None),
        Audience::Everyone { subscribers },
    )?;
    batch.ack_success();
    Ok(Stored {
        source,
        runs: runs.0,
    })
}

pub(super) fn store(part: &RelayPart, tenant: &str, value: i64) -> Stored {
    store_for(part, tenant, value, &[])
}

/// What the reader run of `part` for `node` delivers next.
fn next_delivery(part: &RelayPart, node: &str) -> Forward {
    next_delivery_for(part, &ForwardTarget::readers(named(node)))
}

/// What the session run of `part` for `node` delivers next.
fn next_session_delivery(part: &RelayPart, node: &str) -> Forward {
    next_delivery_for(part, &ForwardTarget::sessions(named(node)))
}

fn next_delivery_for(part: &RelayPart, target: &ForwardTarget) -> Forward {
    match part.next_forward(target) {
        NextForward::Deliver(forward) => forward,
        other => panic!("a batch for {target:?} is due, not {other:?}"),
    }
}

/// Delivers what `part` has for `node`'s runtime readers now, one batch after another, and gives
/// their values.
fn deliver_all(part: &RelayPart, node: &str) -> Vec<i64> {
    deliver_all_for(part, &ForwardTarget::readers(named(node)))
}

/// Delivers what `part` has for `node`'s session subscriptions now, one batch after another, and
/// gives their values.
fn deliver_all_sessions(part: &RelayPart, node: &str) -> Vec<i64> {
    deliver_all_for(part, &ForwardTarget::sessions(named(node)))
}

fn deliver_all_for(part: &RelayPart, target: &ForwardTarget) -> Vec<i64> {
    let mut delivered = Vec::new();
    while let NextForward::Deliver(forward) = part.next_forward(target) {
        let batch = forward.batch.stored.batch();
        delivered.push(value_of(batch));
        if forward.batch.recipients.mode() == AckMode::Attached {
            batch.ack_success();
        }
    }
    delivered
}

/// The senders of a branch on this node take their turns on one way to the relay's owner. The way
/// ends with that owner. A key that returns never goes on with the way of its former branch.
#[test]
fn a_branchs_senders_share_one_way_to_the_owner_and_follow_the_next_one() {
    let unit = undivided_unit(1);
    unit.replace_owner(Some(named("node-2")), None, RouteChange::Planned);
    let part = part_of(&unit, "acme", 1, None);
    let way = part.ingress(&unit.owner_route());
    assert!(StdArc::ptr_eq(&way, &part.ingress(&unit.owner_route())));

    unit.replace_owner(Some(named("node-3")), None, RouteChange::Planned);
    assert!(way.cancellation().is_cancelled());
    let next = part.ingress(&unit.owner_route());
    assert!(!next.cancellation().is_cancelled());
    let returned = part_of(&unit, "acme", 2, None);
    assert!(!StdArc::ptr_eq(
        &next,
        &returned.ingress(&unit.owner_route())
    ));

    unit.end_routes();
    assert!(next.cancellation().is_cancelled());
    let after_the_end = part.ingress(&unit.owner_route());
    assert!(after_the_end.cancellation().is_cancelled());
}

/// A sender that waits for its turn on a way leaves when the way ends, although the sender before it
/// still holds the turn.
#[nervix_primitives::test]
async fn a_sender_leaves_a_way_that_ends_without_waiting_for_the_one_before_it() {
    let unit = undivided_unit(1);
    unit.replace_owner(Some(named("node-2")), None, RouteChange::Planned);
    let way = part_of(&unit, "acme", 1, None).ingress(&unit.owner_route());
    let turn = way
        .lock_for_delivery()
        .await
        .expect("nobody holds the turn yet");
    let next = way.lock_for_delivery();
    tokio::pin!(next);
    assert!(next.as_mut().now_or_never().is_none());

    unit.replace_owner(Some(named("node-3")), None, RouteChange::Planned);

    assert!(next.await.is_none());
    assert!(way.lock_for_delivery().await.is_none());
    drop(turn);
}

/// One run delivers a part's batches for one node. One that the node certainly did not take is the
/// next to go there.
#[test]
fn a_returned_batch_goes_before_the_ones_behind_it() {
    let unit = undivided_unit(2);
    read_on(&unit, "node-2", AckMode::Detached);
    let part = part_of(&unit, "acme", 1, None);
    assert_eq!(
        store(&part, "acme", 1).runs,
        [ForwardTarget::readers(named("node-2"))]
    );
    assert!(store(&part, "acme", 2).runs.is_empty());

    let first = next_delivery(&part, "node-2");
    assert_eq!(value_of(first.batch.stored.batch()), 1);
    part.return_forward(&ForwardTarget::readers(named("node-2")), first.batch);

    assert_eq!(deliver_all(&part, "node-2"), [1, 2]);
    assert_eq!(
        store(&part, "acme", 3).runs,
        [ForwardTarget::readers(named("node-2"))]
    );
}

/// A reader that moves to another node gets what was on its way to it there, in its order. The move
/// waits for the delivery under way, which the former node takes or certainly does not.
#[nervix_primitives::test]
async fn a_moved_readers_batches_follow_it_in_their_order() {
    let unit = undivided_unit(3);
    read_on(&unit, "node-2", AckMode::Attached);
    let part = part_of(&unit, "acme", 1, None);
    let sent = [1, 2, 3].map(|value| store(&part, "acme", value));
    let under_way = next_delivery(&part, "node-2");

    let lost = read_on(&unit, "node-3", AckMode::Attached);
    assert_eq!(lost.len(), 1);
    let former = &lost[0];
    former.withdraw(RouteChange::Planned);
    {
        let settled = former.settled();
        tokio::pin!(settled);
        assert!(
            settled.as_mut().now_or_never().is_none(),
            "a delivery is still under way"
        );
        part.return_forward(&ForwardTarget::readers(named("node-2")), under_way.batch);
        drop(under_way.under_way);
        settled.await;
    }
    assert!(former.begin_delivery().is_none());
    assert!(matches!(
        part.next_forward(&ForwardTarget::readers(named("node-2"))),
        NextForward::Nothing
    ));

    part.reassign_forwards(&unit.remote_readers(), &[]);
    assert_eq!(
        part.take_idle_runs().0,
        [ForwardTarget::readers(named("node-3"))]
    );
    assert_eq!(deliver_all(&part, "node-3"), [1, 2, 3]);
    for stored in sent {
        assert_eq!(source_answer(stored.source).await, AckOutcome::Ack);
    }
    assert_eq!(part.usage().taken, 0);
}

/// A reader that moves to this node reads what was on its way to the node it left, and the batch
/// keeps its place until it does.
#[nervix_primitives::test]
async fn the_batches_of_a_reader_that_moves_here_wait_for_it_here() {
    let unit = undivided_unit(1);
    read_on(&unit, "node-2", AckMode::Attached);
    let part = part_of(&unit, "acme", 1, None);
    let sent = store(&part, "acme", 1);
    let relay = unit.relay();
    let mut here =
        relay
            .readers()
            .register(&test_reader("audit"), AckMode::Attached, relay.unread());

    for former in unit.replace_remote_readers(ReadersElsewhere::default()) {
        former.withdraw(RouteChange::Planned);
    }
    part.reassign_forwards(&unit.remote_readers(), &[]);

    assert!(part.take_idle_runs().0.is_empty());
    assert_eq!(part.usage().taken, 1);
    let batch = here.recv().await.expect("the reader is still registered");
    assert_eq!(value_of(&batch), 1);
    assert_eq!(part.usage().taken, 0);
    batch.ack_success();
    assert_eq!(source_answer(sent.source).await, AckOutcome::Ack);
}

/// A reader that the schedule runs nowhere for now keeps its batches parked in the part while the
/// relay runs (refusing them once the relay ends), whereas one that left the graph has nothing left
/// to read and is acknowledged immediately.
#[rstest::rstest]
#[case::it_runs_nowhere(true)]
#[case::it_left_the_graph(false)]
#[nervix_primitives::test]
async fn the_batches_of_a_reader_without_a_node_are_answered(#[case] unplaced: bool) {
    let unit = undivided_unit(1);
    read_on(&unit, "node-2", AckMode::Attached);
    let part = part_of(&unit, "acme", 1, None);
    let sent = store(&part, "acme", 1);
    let mut nowhere = ReadersElsewhere::default();
    if unplaced {
        nowhere.unplaced = UnplacedReaders::Only(BTreeSet::from([test_reader("audit")]));
    }

    for former in unit.replace_remote_readers(nowhere) {
        former.withdraw(RouteChange::Planned);
    }
    part.reassign_forwards(&unit.remote_readers(), &[]);

    if unplaced {
        assert_eq!(part.usage().taken, 1);
        part.end(RelayEnd::Stopped);
        let answer = source_answer(sent.source).await;
        assert!(matches!(answer, AckOutcome::NoAck(_)), "{answer:?}");
    } else {
        let answer = source_answer(sent.source).await;
        assert_eq!(answer, AckOutcome::Ack);
    }
    assert_eq!(part.usage().taken, 0);
}

/// What no other node has taken when the relay ends here is answered at once: as not processed when
/// the domain stops, as done when a drop destroyed the relay. A delivery that gives up later is
/// answered alike.
#[rstest::rstest]
#[case::it_stops(RelayEnd::Stopped)]
#[case::a_drop_destroys_it(RelayEnd::Dropped)]
#[nervix_primitives::test]
async fn a_relay_that_ends_answers_what_waits_for_other_nodes(#[case] end: RelayEnd) {
    let unit = undivided_unit(2);
    read_on(&unit, "node-2", AckMode::Attached);
    let part = part_of(&unit, "acme", 1, None);
    let sent = [1, 2].map(|value| store(&part, "acme", value));
    let under_way = next_delivery(&part, "node-2");

    part.end(end);
    part.return_forward(&ForwardTarget::readers(named("node-2")), under_way.batch);

    for stored in sent {
        let answer = source_answer(stored.source).await;
        assert_eq!(
            answer == AckOutcome::Ack,
            end == RelayEnd::Dropped,
            "{answer:?}"
        );
    }
    assert!(matches!(
        part.next_forward(&ForwardTarget::readers(named("node-2"))),
        NextForward::Nothing
    ));
    assert!(matches!(part.try_take_turn(), TryTake::Closed));
}

/// A part whose relay stops here takes nothing more, not even from a sender that had its turn
/// already. What it took still goes to the other nodes in its order, the batch of a delivery that
/// comes back first. Only what no node has taken when the relay ends here is refused.
#[nervix_primitives::test]
async fn a_part_that_stops_taking_still_delivers_what_it_took() {
    let unit = undivided_unit(3);
    read_on(&unit, "node-2", AckMode::Attached);
    let part = part_of(&unit, "acme", 1, None);
    let [first, second, third] = [1, 2, 3].map(|value| store(&part, "acme", value));
    let under_way = next_delivery(&part, "node-2");
    let TryTake::Reserved(turn) = part.try_take_turn() else {
        panic!("the batch under way left its place");
    };

    part.stop_taking();
    assert_eq!(part.ended(), Some(RelayEnd::Stopped));
    assert!(matches!(part.try_take_turn(), TryTake::Closed));
    assert_eq!(
        store_from(turn, &part, "acme", 4, &[]).err(),
        Some(NotEntered::RelayEnded(RelayEnd::Stopped))
    );

    part.return_forward(&ForwardTarget::readers(named("node-2")), under_way.batch);
    for expected in [1, 2] {
        let forward = next_delivery(&part, "node-2");
        let batch = forward.batch.stored.batch();
        assert_eq!(value_of(batch), expected);
        batch.ack_success();
    }
    for delivered in [first, second] {
        assert_eq!(source_answer(delivered.source).await, AckOutcome::Ack);
    }

    part.end(RelayEnd::Stopped);
    assert_eq!(
        source_answer(third.source).await,
        AckOutcome::NoAck("relay service lifetime ended".to_string())
    );
    assert!(matches!(
        part.next_forward(&ForwardTarget::readers(named("node-2"))),
        NextForward::Nothing
    ));
}

/// A relay that stops waits for no session on another node. The delivery that waits for one ends
/// and comes back, and then every batch goes there as one that waits for nobody.
#[test]
fn a_part_that_stops_taking_waits_for_no_session_elsewhere() {
    let unit = undivided_unit(2);
    let part = part_of(&unit, "acme", 1, None);
    let subscriber: ClusterNodeName = named("node-2");
    let target = ForwardTarget::sessions(subscriber.clone());
    for value in [1, 2] {
        store_for(&part, "acme", value, std::slice::from_ref(&subscriber));
    }
    let waiting = next_session_delivery(&part, "node-2");
    assert!(matches!(
        waiting.batch.recipients,
        Recipients::Sessions(SessionHandOver::Awaited)
    ));

    part.stop_taking();
    assert!(waiting.slot.cancellation().is_cancelled());
    part.return_forward(&target, waiting.batch);

    for expected in [1, 2] {
        let forward = next_session_delivery(&part, "node-2");
        assert_eq!(value_of(forward.batch.stored.batch()), expected);
        assert!(matches!(
            forward.batch.recipients,
            Recipients::Sessions(SessionHandOver::Offered)
        ));
        assert!(!forward.slot.cancellation().is_cancelled());
    }
    assert!(matches!(part.next_forward(&target), NextForward::Nothing));
}

/// A node that runs both a runtime reader and a `BLOCKING` session subscription gets two
/// independent deliveries: the reader's carries transit with `RoutedSessions::Served`, and the
/// session's carries no transit, so an unread subscription holds back senders without keeping a
/// planned drain (`ENTITY_PAUSE`) waiting.
#[test]
fn a_reader_and_a_session_on_the_same_node_forward_independently() {
    let unit = undivided_unit(1);
    read_on(&unit, "node-2", AckMode::Attached);
    let part = part_of(&unit, "acme", 1, None);
    let peer: ClusterNodeName = named("node-2");

    let stored = store_for(&part, "acme", 1, std::slice::from_ref(&peer));
    assert_eq!(
        stored.runs,
        [
            ForwardTarget::readers(peer.clone()),
            ForwardTarget::sessions(peer.clone()),
        ]
    );
    assert_eq!(unit.outstanding_len(), 1);

    let reader_forward = next_delivery(&part, "node-2");
    assert!(matches!(
        reader_forward.batch.recipients,
        Recipients::Readers {
            sessions: RoutedSessions::Served,
            ..
        }
    ));
    let session_forward = next_session_delivery(&part, "node-2");
    assert!(matches!(
        session_forward.batch.recipients,
        Recipients::Sessions(SessionHandOver::Awaited)
    ));

    // Completing the reader's delivery releases transit even while the session delivery still waits.
    reader_forward.batch.stored.batch().ack_success();
    drop(reader_forward);
    assert_eq!(unit.outstanding_len(), 0);
    drop(session_forward);
    assert_eq!(part.usage().taken, 0);
}

/// What a sender put into a branch before the branch ended reaches another node before what it put
/// into the branch of the same key that came next.
#[test]
fn a_later_branch_goes_after_the_batches_of_the_one_before_it() {
    let unit = undivided_unit(1);
    read_on(&unit, "node-2", AckMode::Detached);
    let node = ForwardTarget::readers(named("node-2"));
    let earlier = part_of(&unit, "acme", 1, None);
    let run = earlier.begin_use().expect("the branch goes on");
    store(&earlier, "acme", 1);
    earlier.follow(BranchStanding::Ended);
    let later = part_of(&unit, "acme", 2, Some(earlier.clone()));
    store(&later, "acme", 2);

    let NextForward::After(taken_up) = later.next_forward(&node) else {
        panic!("the earlier branch has a batch for the node");
    };
    let under_way = next_delivery(&earlier, "node-2");
    assert!(
        taken_up.is_cancelled(),
        "whoever waits looks again once a batch left the queue"
    );
    let NextForward::After(delivered) = later.next_forward(&node) else {
        panic!("the earlier batch may still come back");
    };
    drop(under_way);
    assert!(matches!(earlier.next_forward(&node), NextForward::Nothing));
    assert!(delivered.is_cancelled());

    drop(run);
    assert_eq!(deliver_all(&later, "node-2"), [2]);
    assert!(
        earlier.begin_use().is_none(),
        "the ended branch's part went with its last use"
    );
}

/// Batches of branches this node knows nothing of any more share one part. A new branch waits for
/// those of its own key there, and not for another key's.
#[test]
fn a_new_branch_waits_only_for_batches_of_its_own_key() {
    let unit = undivided_unit(1);
    read_on(&unit, "node-2", AckMode::Detached);
    let node = ForwardTarget::readers(named("node-2"));
    let over = RelayPart::after_branches(unit.clone());
    let _kept = over.begin_use().expect("nothing used the part yet");
    store(&over, "globex", 1);
    let acme = part_of(&unit, "acme", 1, Some(over.clone()));
    let globex = part_of(&unit, "globex", 1, Some(over.clone()));
    store(&acme, "acme", 2);
    store(&globex, "globex", 3);

    assert_eq!(deliver_all(&acme, "node-2"), [2]);
    assert!(matches!(globex.next_forward(&node), NextForward::After(_)));
    assert_eq!(deliver_all(&over, "node-2"), [1]);
    assert_eq!(deliver_all(&globex, "node-2"), [3]);
}

/// Decisions delivered after releasing the partition lock carry monotonic sequences, so a stale
/// earlier notification can never overwrite a newer standing on a branch's relay part.
#[test]
fn an_earlier_decision_sequence_never_overwrites_a_newer_branch_standing() {
    let unit = undivided_unit(1);
    let acme = string_branch_key("tenant", "acme").expect("one string field forms a key");
    let (part, _used) = RelayPart::of_branch_used(
        unit.clone(),
        PartBranch {
            fingerprint: acme.fingerprint(),
            key: acme,
            incarnation: 1,
        },
        BranchStanding::Held,
        5,
        None,
    );
    // An older decision from before this part was created cannot mark it Ended.
    part.follow_at(BranchStanding::Ended, 4);
    assert_eq!(
        part.inner().contents.lock().lifetime,
        PartLifetime::Kept(BranchStanding::Held)
    );
    // A newer decision updates standing, and an older one arriving afterwards is ignored.
    part.follow_at(BranchStanding::Draining, 7);
    part.follow_at(BranchStanding::Held, 6);
    assert_eq!(
        part.inner().contents.lock().lifetime,
        PartLifetime::Kept(BranchStanding::Draining)
    );
    part.follow_at(BranchStanding::Ended, 8);
    assert_eq!(
        part.inner().contents.lock().lifetime,
        PartLifetime::Kept(BranchStanding::Ended)
    );
}

/// Nodes subscribe to a relay and leave again for as long as a branch lives, so its part keeps a
/// queue for those that read it now and for one to which a batch is still on its way.
#[test]
fn a_part_forgets_the_subscribers_that_left() {
    let unit = undivided_unit(2);
    let part = part_of(&unit, "acme", 1, None);
    let queues = || part.inner().contents.lock().forwarding.len();
    for value in 1..=256 {
        let subscriber = format!("node-{value}");
        store_for(&part, "acme", value, &[named(&subscriber)]);
        assert_eq!(queues(), 1);
        assert_eq!(deliver_all_sessions(&part, &subscriber), [value]);
    }

    store_for(&part, "acme", 257, &[named("leaving")]);
    let under_way = next_session_delivery(&part, "leaving");
    store_for(&part, "acme", 258, &[named("staying")]);
    assert_eq!(queues(), 2);
    drop(under_way);
    assert!(deliver_all_sessions(&part, "leaving").is_empty());
    assert_eq!(deliver_all_sessions(&part, "staying"), [258]);
    store_for(&part, "acme", 259, &[named("staying")]);
    assert_eq!(queues(), 1);
}

/// A run of one of the branch's parts for one node.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RunOf {
    lifetime: usize,
    target: ForwardTarget,
}

/// One sender's batches of the key `acme` on their way to their one reader, through however many
/// lifetimes the branch has and wherever the reader runs.
struct BatchesOnTheirWay {
    unit: Arc<RelayUnit>,
    /// The part of each lifetime of the branch, oldest first.
    lifetimes: Vec<RelayPart>,
    reader_on: &'static str,
    /// Every run keeps the part whose batches it delivers.
    runs: BTreeMap<RunOf, PartUse>,
    under_way: BTreeMap<RunOf, Forward>,
    sources: Vec<AckCompletion>,
    received: Vec<i64>,
    /// The last position used on each delivery channel.
    positions: HashMap<[u8; 16], u64>,
}

impl BatchesOnTheirWay {
    const NODES: [&'static str; 2] = ["node-2", "node-3"];

    fn new() -> Self {
        let unit = undivided_unit(3);
        read_on(&unit, Self::NODES[0], AckMode::Attached);
        let first = part_of(&unit, "acme", 1, None);
        Self {
            unit,
            lifetimes: vec![first],
            reader_on: Self::NODES[0],
            runs: BTreeMap::new(),
            under_way: BTreeMap::new(),
            sources: Vec::new(),
            received: Vec::new(),
            positions: HashMap::default(),
        }
    }

    fn current(&self) -> (usize, &RelayPart) {
        let last = self.lifetimes.len() - 1;
        (last, &self.lifetimes[last])
    }

    /// The sender puts its next batch in, if the branch has room for it.
    fn send(&mut self) {
        let (lifetime, part) = self.current();
        let usage = part.usage();
        if usage.taken == usage.capacity.get() {
            return;
        }
        let value = i64::try_from(self.sources.len()).expect("a case sends a few batches") + 1;
        let stored = store(part, "acme", value);
        self.sources.push(stored.source);
        self.start(lifetime, stored.runs);
    }

    fn start(&mut self, lifetime: usize, targets: Vec<ForwardTarget>) {
        for target in targets {
            let keeps_part = self.lifetimes[lifetime]
                .begin_use()
                .expect("a batch that waits for a run keeps its part");
            let before = self.runs.insert(RunOf { lifetime, target }, keeps_part);
            assert!(before.is_none(), "one run at a time delivers a queue");
        }
    }

    /// The branch ends and its key comes back at once.
    fn end_branch(&mut self) {
        let (lifetime, part) = self.current();
        let earlier = part.clone();
        earlier.follow(BranchStanding::Ended);
        let incarnation = u64::try_from(lifetime).expect("a case ends a few branches") + 2;
        let next = part_of(&self.unit, "acme", incarnation, Some(earlier));
        self.lifetimes.push(next);
    }

    /// The reader moves to the other node. The node it leaves took the batch on its way to it when
    /// `taken` says so, and certainly did not otherwise.
    fn move_reader(&mut self, taken: bool) {
        self.reader_on = Self::NODES[usize::from(self.reader_on == Self::NODES[0])];
        let lost = read_on(&self.unit, self.reader_on, AckMode::Attached);
        for former in &lost {
            former.withdraw(RouteChange::Planned);
        }
        for run in self.under_way.keys().cloned().collect::<Vec<_>>() {
            self.settle(&run, taken);
        }
        for former in &lost {
            assert!(former.settled().now_or_never().is_some());
        }
        for part in &self.lifetimes {
            part.reassign_forwards(&self.unit.remote_readers(), &[]);
        }
        for lifetime in 0..self.lifetimes.len() {
            let idle = self.lifetimes[lifetime].take_idle_runs();
            self.start(lifetime, idle.0);
        }
    }

    /// The run `pick` names does its next step. Gives whether that changed anything.
    fn advance(&mut self, pick: usize, taken: bool) -> bool {
        let Some(count) = NonZeroUsize::new(self.runs.len()) else {
            return false;
        };
        let run = self
            .runs
            .keys()
            .nth(pick % count)
            .expect("the pick is below the number of runs")
            .clone();
        if self.under_way.contains_key(&run) {
            self.settle(&run, taken);
            return true;
        }
        match self.lifetimes[run.lifetime].next_forward(&run.target) {
            NextForward::Deliver(forward) => {
                assert_eq!(
                    run.target,
                    ForwardTarget::readers(named(self.reader_on)),
                    "the reader runs there"
                );
                let delivery = forward.slot.next_delivery();
                let before = self
                    .positions
                    .insert(delivery.channel_incarnation, delivery.sequence);
                let expected = match before {
                    Some(before) => before + 1,
                    None => 0,
                };
                assert_eq!(delivery.sequence, expected, "a channel skips no position");
                self.under_way.insert(run, forward);
                true
            }
            NextForward::After(looks_again) => {
                assert!(!looks_again.is_cancelled());
                false
            }
            NextForward::Nothing => {
                self.runs.remove(&run);
                true
            }
        }
    }

    fn settle(&mut self, run: &RunOf, taken: bool) {
        let forward = self
            .under_way
            .remove(run)
            .expect("the run has a delivery under way");
        if taken {
            let batch = forward.batch.stored.batch();
            self.received.push(value_of(batch));
            batch.ack_success();
        } else {
            self.lifetimes[run.lifetime].return_forward(&run.target, forward.batch);
        }
    }

    /// Lets every run finish and checks what the reader got.
    fn finish(mut self) {
        while !self.runs.is_empty() {
            let mut advanced = false;
            for pick in 0..self.runs.len() {
                advanced |= self.advance(pick, true);
            }
            assert!(advanced, "no run waits for ever: {:?}", self.runs.keys());
        }
        let sent = i64::try_from(self.sources.len()).expect("a case sends a few batches");
        assert_eq!(self.received, (1..=sent).collect::<Vec<_>>());
        for source in self.sources {
            assert_eq!(source.wait().now_or_never(), Some(AckOutcome::Ack));
        }
        let current = self.lifetimes.len() - 1;
        for (lifetime, part) in self.lifetimes.iter().enumerate() {
            assert_eq!(part.usage().taken, 0);
            assert!(part.inner().contents.lock().forwarding.len() <= Self::NODES.len());
            assert_eq!(
                part.begin_use().is_some(),
                lifetime == current,
                "a part leaves with its branch once nothing uses it"
            );
        }
    }
}

/// A branch may end and its key come back, its reader may move, and a delivery may fail, in any
/// order. What one sender sent reaches the reader once and in the order it was sent, every channel
/// numbers its deliveries without a gap, and nothing of an ended branch is left behind.
#[test]
fn bolero_a_branchs_batches_reach_a_reader_elsewhere_once_and_in_order() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(96)
        .for_each(|bytes: &[u8]| {
            let mut batches = BatchesOnTheirWay::new();
            for byte in bytes {
                let choice = usize::from(byte / 8);
                match byte % 8 {
                    0..=2 => batches.send(),
                    3..=5 => {
                        batches.advance(choice, choice % 4 != 0);
                    }
                    6 => batches.end_branch(),
                    _ => batches.move_reader(choice % 2 == 0),
                }
            }
            batches.finish();
        });
}

/// What a sender pays for its way to the owner once it is bound, and what a branch's part costs from
/// its first batch to its end.
#[test]
#[ignore = "same-host measurement of a bound branch's way to its owner and of branch churn"]
fn relay_part_cost() {
    let unit = undivided_unit(1);
    unit.replace_owner(Some(named("node-2")), None, RouteChange::Planned);
    let part = part_of(&unit, "acme", 1, None);
    let route = unit.owner_route();
    let retained = part.ingress(&route);
    let allocated = tikv_jemalloc_ctl::thread::allocatedp::read().expect("server uses jemalloc");
    let deallocated =
        tikv_jemalloc_ctl::thread::deallocatedp::read().expect("server uses jemalloc");
    let read_counter = |counter: tikv_jemalloc_ctl::thread::ThreadLocal<u64>| {
        // SAFETY: Only the two counters acquired by this synchronous test are read on its own
        // thread, before that thread starts cleanup.
        unsafe { counter.get() }
    };
    for sample in 0..5 {
        let mut timings = Vec::with_capacity(10_000);
        let before = read_counter(allocated);
        let whole = Instant::now();
        for _ in 0..10_000 {
            let start = Instant::now();
            std::hint::black_box(part.ingress(&route));
            timings.push(start.elapsed().as_nanos());
        }
        let elapsed = whole.elapsed();
        let bytes = read_counter(allocated) - before;
        timings.sort_unstable();
        println!(
            "relay-part-way sample={sample} operations=10000 ns_per_operation={} p50_ns={} \
             p95_ns={} p99_ns={} allocated_bytes={bytes}",
            elapsed.as_nanos() / 10_000,
            timings[5000],
            timings[9500],
            timings[9900]
        );
        assert_eq!(
            bytes, 0,
            "a bound sender's way to the owner allocates nothing"
        );
    }
    drop(retained);
    let allocated_before = read_counter(allocated);
    let freed_before = read_counter(deallocated);
    let start = Instant::now();
    for incarnation in 0..10_000 {
        let part = part_of(&unit, "acme", incarnation, None);
        std::hint::black_box(part.ingress(&route));
        part.follow(BranchStanding::Ended);
        assert!(part.begin_use().is_none());
    }
    println!(
        "relay-part-churn cycles=10000 ns_per_cycle={} allocated_bytes={} deallocated_bytes={}",
        start.elapsed().as_nanos() / 10_000,
        read_counter(allocated) - allocated_before,
        read_counter(deallocated) - freed_before
    );
}
