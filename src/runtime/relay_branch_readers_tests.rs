//! Batches of a relay whose reader runs a task for each branch.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Where a batch waits before its branch has a task and after that task is gone, the
//!   order in which the branch reads its batches, the place a batch keeps until then, and who
//!   answers for it when nobody will read it.
//! - **Depends on.** The production relay boundary, the branch table test partition and the shared
//!   relay test helpers.
//! - **Must not know.** What a processor does with a batch, or how its unit decides that a branch
//!   needs a task.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::task::{Context, Poll, Waker};

use futures_util::FutureExt as _;
use nervix_primitives::sync::blocking;
use nervix_relay_channel::{Ticket, TryTake};

use super::{
    following_tests::{TenantRelays, bound, concrete, tenant},
    *,
};
use crate::{
    runtime::{
        relay_branch_readers::{RelayBranchFanIn, RelayBranchReaders, WaitingBatch},
        relay_held_messages::RelayHeldMessages,
        relay_part::{Audience, PartUse, RelayEnd},
        relay_readers::{KeptReaders, RelayTryRecv},
        relay_sending::Sender,
        relay_transit::RelayTransitStay,
    },
    runtime_ack::AckCompletion,
};

/// What the source of a refused batch learns when the reader is gone.
fn reader_ended() -> AckOutcome {
    AckOutcome::NoAck("the relay's reader ended before it took the batch".to_string())
}

/// A processor's unit reads `orders`, and each of its branches will read for itself.
pub(in crate::runtime::relay_boundary) fn unit_reading(
    relays: &TenantRelays,
) -> RelayBranchReaders {
    relays.orders.fanout.register_branch_readers(
        &test_reader("scorer"),
        AckMode::Attached,
        Unit::SINGLE,
    )
}

/// The task of the branch `name` in its lifetime `incarnation` begins to read.
pub(in crate::runtime::relay_boundary) fn branch_reading(
    unit: &RelayBranchReaders,
    name: &str,
    incarnation: u64,
) -> RelayBranchFanIn {
    unit.attach(part_read(unit, name, incarnation))
}

/// The part that the task of the branch `name` in its lifetime `incarnation` reads.
pub(in crate::runtime::relay_boundary) fn part_read(
    unit: &RelayBranchReaders,
    name: &str,
    incarnation: u64,
) -> PartUse {
    unit.part_of(&tenant(name), incarnation)
        .expect("the partition is installed here")
}

/// Puts a batch of `name` that carries `value` into `part`, which has a free place, as the relay's
/// owner does.
pub(in crate::runtime::relay_boundary) fn put(
    part: &PartUse,
    name: &str,
    value: i64,
) -> AckCompletion {
    let part = part.part();
    let TryTake::Reserved(turn) = part.try_take_turn() else {
        panic!("the branch {name} has a free place for {value}");
    };
    let (acks, source) = AckSet::root();
    let batch = valued_batch(tenant(name), value, acks);
    let hold = RelayHeldMessages::admit_local(
        part.unit().relay().held_messages(),
        batch.message_count(),
        batch.held_bytes(),
    )
    .expect("no drop discarded the relay's messages");
    let transit = Arc::new(RelayTransitStay::begin(part.unit().transit().clone()));
    let runs = part
        .publish(
            turn,
            &batch,
            hold,
            transit,
            Sender::Producer(None),
            Audience::Everyone { subscribers: &[] },
        )
        .expect("the relay goes on");
    assert!(runs.0.is_empty(), "no other node reads the relay");
    batch.ack_success();
    source
}

/// The batch the branch reads next, which it answers as done.
fn read(branch: &mut RelayBranchFanIn) -> i64 {
    match branch.try_recv_with_quiesce(None) {
        RelayTryRecv::Batch((batch, _)) => {
            batch.ack_success();
            value_of(&batch)
        }
        RelayTryRecv::Empty => panic!("no batch waits for the branch"),
        RelayTryRecv::Closed => panic!("the branch's reader ended"),
    }
}

fn has_nothing_to_read(branch: &mut RelayBranchFanIn) -> bool {
    matches!(branch.try_recv_with_quiesce(None), RelayTryRecv::Empty)
}

/// The keys of the batches that wait with the unit now, oldest first.
fn waiting(unit: &RelayBranchReaders) -> Vec<Option<BranchKey>> {
    waiting_batches(unit)
        .into_iter()
        .map(|waiting| waiting.key)
        .collect()
}

fn waiting_batches(unit: &RelayBranchReaders) -> Vec<WaitingBatch> {
    let cx = Context::from_waker(Waker::noop());
    let mut found = Vec::new();
    let mut seen: Option<Ticket> = None;
    while let Poll::Ready(Some(batch)) = unit.poll_waiting(seen, &cx) {
        seen = Some(batch.ticket);
        found.push(batch);
    }
    found
}

/// A batch that comes before its branch has a task waits with the unit. The task finds it first, and
/// what comes later goes to the branch without passing the unit.
#[nervix_primitives::test]
async fn a_batch_waits_with_the_unit_until_its_branch_reads_for_itself() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    let unit = unit_reading(&relays);
    let to_acme = bound(&relays.orders, "acme", None);
    let to_globex = bound(&relays.orders, "globex", None);
    let of_acme = put(&to_acme, "acme", 1);
    let of_globex = put(&to_globex, "globex", 10);
    assert_eq!(waiting(&unit), [tenant("acme"), tenant("globex")]);

    let mut acme = branch_reading(&unit, "acme", 1);
    assert_eq!(
        waiting(&unit),
        [tenant("globex")],
        "the branch took over what is its own and nothing else"
    );
    assert_eq!(read(&mut acme), 1);
    assert_eq!(source_answer(of_acme).await, AckOutcome::Ack);

    let next = put(&to_acme, "acme", 2);
    assert_eq!(waiting(&unit), [tenant("globex")]);
    assert_eq!(read(&mut acme), 2);
    assert_eq!(source_answer(next).await, AckOutcome::Ack);

    let mut globex = branch_reading(&unit, "globex", 2);
    assert_eq!(read(&mut globex), 10);
    assert_eq!(source_answer(of_globex).await, AckOutcome::Ack);
    assert_eq!(waiting(&unit), []);
}

/// A branch whose task takes nothing keeps its senders waiting, and no other branch's.
#[nervix_primitives::test]
async fn a_branch_that_stands_still_holds_back_its_own_senders_alone() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    let unit = unit_reading(&relays);
    let mut acme = branch_reading(&unit, "acme", 1);
    let mut globex = branch_reading(&unit, "globex", 2);
    let batch = |name: &str, value| valued_batch(tenant(name), value, AckSet::empty());

    relays
        .send(&batch("acme", 1))
        .await
        .expect("the branch has a free place");
    let second = batch("acme", 2);
    let sent = relays.send(&second);
    tokio::pin!(sent);
    assert!(sent.as_mut().now_or_never().is_none());

    for value in 10..13 {
        relays
            .send(&batch("globex", value))
            .await
            .expect("the other branch has a free place each time");
        assert_eq!(read(&mut globex), value);
    }
    assert!(sent.as_mut().now_or_never().is_none());

    assert_eq!(read(&mut acme), 1);
    sent.await.expect("the freed place goes to the sender");
    assert_eq!(read(&mut acme), 2);
}

/// What a task leaves waits for the branch's next task, in its order and in its places.
#[nervix_primitives::test]
async fn a_task_that_ends_leaves_its_batches_to_the_branchs_next_task() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    relays
        .orders
        .fanout
        .set_capacity(NonZeroUsize::new(3).expect("three is not zero"));
    let unit = unit_reading(&relays);
    let to_acme = bound(&relays.orders, "acme", None);
    let mut acme = branch_reading(&unit, "acme", 1);
    let mut sources = Vec::new();
    for value in 1..=3 {
        sources.push(put(&to_acme, "acme", value));
    }
    assert_eq!(read(&mut acme), 1);
    let of_globex = put(&bound(&relays.orders, "globex", None), "globex", 10);

    drop(acme);
    assert_eq!(
        waiting(&unit),
        [tenant("globex"), tenant("acme"), tenant("acme")]
    );
    assert_eq!(to_acme.part().usage().taken, 2, "each keeps its place");
    sources.push(put(&to_acme, "acme", 4));

    let mut next = branch_reading(&unit, "acme", 1);
    for value in 2..=4 {
        assert_eq!(read(&mut next), value);
    }
    assert!(has_nothing_to_read(&mut next));
    assert_eq!(to_acme.part().usage().taken, 0);
    for source in sources {
        assert_eq!(source_answer(source).await, AckOutcome::Ack);
    }
    assert!(of_globex.wait().now_or_never().is_none());
}

/// A task that attaches while the one before it still holds its end takes over what that one had not
/// taken.
#[nervix_primitives::test]
async fn a_task_that_replaces_another_goes_on_with_its_batches() {
    let relays = TenantRelays::following([("acme", 1)]);
    let unit = unit_reading(&relays);
    let to_acme = bound(&relays.orders, "acme", None);
    let mut before = branch_reading(&unit, "acme", 1);
    let source = put(&to_acme, "acme", 1);

    let mut next = branch_reading(&unit, "acme", 1);
    assert!(matches!(
        before.try_recv_with_quiesce(None),
        RelayTryRecv::Closed
    ));
    assert_eq!(read(&mut next), 1);
    assert_eq!(source_answer(source).await, AckOutcome::Ack);

    drop(before);
    let later = put(&to_acme, "acme", 2);
    assert_eq!(read(&mut next), 2, "the task that left is not the reader");
    assert_eq!(source_answer(later).await, AckOutcome::Ack);
}

/// A sender still bound to a lifetime that ended puts its last batch there, and the next one into
/// the key's next lifetime. The task of that lifetime reads them in this order.
#[nervix_primitives::test]
async fn a_late_batch_of_an_earlier_lifetime_stays_ahead_of_what_its_sender_sent_next() {
    let relays = TenantRelays::following([("acme", 1)]);
    let unit = unit_reading(&relays);
    let late_sender = bound(&relays.orders, "acme", Some(1));
    relays.partition.replace(2, [(concrete("acme"), 2)]);
    let mut acme = branch_reading(&unit, "acme", 2);
    let to_acme = bound(&relays.orders, "acme", Some(2));
    assert!(!to_acme.part().same(late_sender.part()));

    let late = put(&late_sender, "acme", 1);
    let next = put(&to_acme, "acme", 2);
    assert!(
        has_nothing_to_read(&mut acme),
        "the unit has not handed the late batch on yet"
    );
    assert_eq!(waiting(&unit), [tenant("acme"), tenant("acme")]);

    assert!(unit.hand_on(&part_read(&unit, "acme", 2)));
    assert_eq!(waiting(&unit), []);
    assert_eq!(read(&mut acme), 1);
    assert_eq!(read(&mut acme), 2);
    assert_eq!(source_answer(late).await, AckOutcome::Ack);
    assert_eq!(source_answer(next).await, AckOutcome::Ack);

    drop(late_sender);
    let last = put(&to_acme, "acme", 3);
    assert_eq!(read(&mut acme), 3);
    assert_eq!(source_answer(last).await, AckOutcome::Ack);
}

/// A batch can come before this node knows its branch. Whoever then reads the branch finds it.
#[nervix_primitives::test]
async fn a_batch_of_a_branch_this_node_learns_of_later_waits_for_its_task() {
    let relays = TenantRelays::following([]);
    let unit = unit_reading(&relays);
    let early = put(&bound(&relays.orders, "acme", None), "acme", 1);
    assert_eq!(waiting(&unit), [tenant("acme")]);

    relays.partition.replace(2, [(concrete("acme"), 2)]);
    let next = put(&bound(&relays.orders, "acme", None), "acme", 2);
    let mut acme = branch_reading(&unit, "acme", 2);
    assert_eq!(read(&mut acme), 1);
    assert_eq!(read(&mut acme), 2);
    assert_eq!(source_answer(early).await, AckOutcome::Ack);
    assert_eq!(source_answer(next).await, AckOutcome::Ack);
}

/// The unit takes a batch that no branch will ever read, to answer it. It counts as the node's work
/// before the relay stops counting it.
#[nervix_primitives::test]
async fn a_unit_answers_for_a_batch_that_has_no_branch() {
    let relays = TenantRelays::following([]);
    let unit = unit_reading(&relays);
    let backlog = unit.backlog();
    let source = put(&bound(&relays.orders, "acme", None), "acme", 1);
    let [found] = waiting_batches(&unit)
        .try_into()
        .expect("one batch waits with the unit");
    assert_eq!(backlog.len(), 1);

    let counters = Arc::new(NodeQuiesceCounters::default());
    let (batch, work) = unit
        .take_waiting(found.ticket, &counters)
        .expect("nobody else took the batch");
    assert_eq!((value_of(&batch), backlog.len()), (1, 0));
    assert!(unit.take_waiting(found.ticket, &counters).is_none());
    for acks in &batch.acks {
        acks.no_ack("no branch takes the batch".to_string());
    }
    drop(work);
    assert_eq!(
        source_answer(source).await,
        AckOutcome::NoAck("no branch takes the batch".to_string())
    );
    assert_eq!(waiting(&unit), []);
}

/// A reader is gone once nobody holds an end of it: neither its unit nor the task of a branch. Every
/// batch it has not taken is refused then, wherever it waits.
#[nervix_primitives::test]
async fn the_last_end_of_a_reader_refuses_what_its_branches_and_its_unit_hold() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    let unit = unit_reading(&relays);
    let acme = branch_reading(&unit, "acme", 1);
    let of_acme = put(&bound(&relays.orders, "acme", None), "acme", 1);
    let of_globex = put(&bound(&relays.orders, "globex", None), "globex", 10);
    let kept = {
        let mut kept = KeptReaders::default();
        relays.orders.fanout.keep_readers(&mut kept);
        kept
    };

    drop(unit);
    drop(acme);
    assert_eq!(
        relays.orders.fanout.outstanding_work_len(),
        2,
        "a change that replaces the reader holds it, so both batches wait"
    );
    let unit = unit_reading(&relays);
    assert_eq!(waiting(&unit), [tenant("globex"), tenant("acme")]);
    let acme = branch_reading(&unit, "acme", 1);

    drop(kept);
    drop(unit);
    assert_eq!(relays.orders.fanout.outstanding_work_len(), 2);
    drop(acme);
    assert_eq!(source_answer(of_acme).await, reader_ended());
    assert_eq!(source_answer(of_globex).await, reader_ended());
    assert_eq!(relays.orders.fanout.outstanding_work_len(), 0);
}

/// A drop destroys the reader: what none of its branches took comes back to be counted and answered
/// as done, and what still comes counts as done too.
#[nervix_primitives::test]
async fn a_dropped_reader_gives_back_what_its_branches_and_its_unit_hold() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    let unit = unit_reading(&relays);
    let mut acme = branch_reading(&unit, "acme", 1);
    let to_acme = bound(&relays.orders, "acme", None);
    let of_acme = put(&to_acme, "acme", 1);
    let of_globex = put(&bound(&relays.orders, "globex", None), "globex", 10);

    let mut released = Vec::new();
    for batch in unit.depart_releasing() {
        released.push(value_of(&batch));
        batch.ack_success();
    }
    released.sort_unstable();
    assert_eq!(released, [1, 10]);
    assert_eq!(source_answer(of_acme).await, AckOutcome::Ack);
    assert_eq!(source_answer(of_globex).await, AckOutcome::Ack);
    assert!(matches!(
        acme.try_recv_with_quiesce(None),
        RelayTryRecv::Closed
    ));

    let late = put(&to_acme, "acme", 2);
    assert_eq!(source_answer(late).await, AckOutcome::Ack);
    assert!(unit.depart_releasing().is_empty());
    let mut after = branch_reading(&unit, "globex", 2);
    assert!(
        matches!(after.try_recv_with_quiesce(None), RelayTryRecv::Closed),
        "a task that comes after the drop has nothing to read"
    );
}

/// A reader that registers anew starts with nothing, although a branch's task of the former one is
/// still there.
#[nervix_primitives::test]
async fn a_reader_that_begins_anew_finds_nothing_of_the_one_before_it() {
    let relays = TenantRelays::following([("acme", 1)]);
    let former = unit_reading(&relays);
    let mut former_acme = branch_reading(&former, "acme", 1);
    let to_acme = bound(&relays.orders, "acme", None);
    let refused = put(&to_acme, "acme", 1);

    relays.orders.fanout.withdraw_reader(&test_reader("scorer"));
    assert_eq!(source_answer(refused).await, reader_ended());
    let unit = unit_reading(&relays);
    let mut acme = branch_reading(&unit, "acme", 1);
    let source = put(&to_acme, "acme", 2);
    assert!(matches!(
        former_acme.try_recv_with_quiesce(None),
        RelayTryRecv::Closed
    ));
    drop(former_acme);
    drop(former);
    assert_eq!(read(&mut acme), 2);
    assert_eq!(source_answer(source).await, AckOutcome::Ack);
}

/// A relay that ends here answers what its branches and the units of its readers hold.
#[nervix_primitives::test]
async fn a_relay_that_ends_answers_for_what_nobody_took() {
    let stopped = AckOutcome::NoAck("relay service lifetime ended".to_string());
    for (end, answer) in [
        (RelayEnd::Stopped, stopped),
        (RelayEnd::Dropped, AckOutcome::Ack),
    ] {
        let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
        let unit = unit_reading(&relays);
        let mut acme = branch_reading(&unit, "acme", 1);
        let of_acme = put(&bound(&relays.orders, "acme", None), "acme", 1);
        let of_globex = put(&bound(&relays.orders, "globex", None), "globex", 10);

        relays.orders.fanout.end_execution(end);

        assert_eq!(source_answer(of_acme).await, answer);
        assert_eq!(source_answer(of_globex).await, answer);
        assert!(matches!(
            acme.try_recv_with_quiesce(None),
            RelayTryRecv::Closed
        ));
        assert_eq!(relays.orders.fanout.outstanding_work_len(), 0);
        drop(acme);
        assert!(unit.depart_releasing().is_empty());
    }
}

/// The wait for what the relay holds lasts until each batch that was unread when it began was read,
/// in whichever place it waited, and no longer.
#[nervix_primitives::test]
async fn the_wait_for_what_the_relay_holds_outlasts_every_batch_that_waits() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    let unit = unit_reading(&relays);
    let mut acme = branch_reading(&unit, "acme", 1);
    let to_acme = bound(&relays.orders, "acme", None);
    let _of_acme = put(&to_acme, "acme", 1);
    let _of_globex = put(&bound(&relays.orders, "globex", None), "globex", 10);

    let finished = relays.orders.fanout.finishes_what_it_holds();
    tokio::pin!(finished);
    assert!(finished.as_mut().now_or_never().is_none());
    assert_eq!(read(&mut acme), 1);
    let _later = put(&to_acme, "acme", 2);
    assert!(
        finished.as_mut().now_or_never().is_none(),
        "the other batch waits with the unit"
    );
    let mut globex = branch_reading(&unit, "globex", 2);
    assert!(
        finished.as_mut().now_or_never().is_none(),
        "it is still unread once its branch has a task"
    );
    assert_eq!(read(&mut globex), 10);
    timeout(Duration::from_secs(5), finished)
        .await
        .expect("the batch that came later holds nothing up");
    assert_eq!(read(&mut acme), 2);
}

/// A unit that saw every batch hears of the next one that has no task to go to, and of no other.
#[nervix_primitives::test]
async fn a_unit_hears_only_of_batches_that_wait_with_it() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    let unit = unit_reading(&relays);
    let mut acme = branch_reading(&unit, "acme", 1);
    let seen = blocking::Mutex::new(None);
    let next = || {
        std::future::poll_fn(|cx| {
            let found = std::task::ready!(unit.poll_waiting(*seen.lock(), cx));
            let found = found.expect("the unit holds its reader");
            *seen.lock() = Some(found.ticket);
            Poll::Ready(found.key)
        })
    };
    let hearing = next();
    tokio::pin!(hearing);
    assert!(hearing.as_mut().now_or_never().is_none());

    let _of_acme = put(&bound(&relays.orders, "acme", None), "acme", 1);
    assert!(hearing.as_mut().now_or_never().is_none());
    assert_eq!(read(&mut acme), 1);

    let _of_globex = put(&bound(&relays.orders, "globex", None), "globex", 10);
    assert_eq!(hearing.await, tenant("globex"));
    assert!(next().now_or_never().is_none(), "the unit saw it already");
    let _again = put(&bound(&relays.orders, "acme", None), "acme", 2);
    drop(acme);
    assert_eq!(
        next().await,
        tenant("acme"),
        "what a task leaves is news to the unit"
    );
}
