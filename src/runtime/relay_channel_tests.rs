//! Unit tests for the relay fan-out channel and its receiver audiences.
//!
//! Layer: test harness.
//! - **Owns.** Deterministic checks of relay broadcast admission, consumer departure, capacity
//!   updates, and scoped audience delivery.
//! - **Depends on.** The relay channel types in `super`.
//! - **Must not know.** Relays, branches, batches, acknowledgements, or graph node loops.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use meticulous::ResultExt as _;

use super::{RelayBroadcast, RelayDepartures, RelayTryBroadcast, RelayTryRecv};

#[nervix_primitives::test]
async fn a_consumer_that_departs_releasing_takes_back_what_was_delivered_to_it() {
    let channel = RelayBroadcast::with_capacity(capacity(2));
    let mut departing = channel.new_receiver();
    let mut staying = channel.new_receiver();
    let delivered = channel
        .broadcast(1)
        .await
        .assured("both consumers have room");
    assert_eq!(delivered, RelayDepartures::default());

    assert_eq!(departing.depart_releasing(), vec![1]);
    assert_eq!(staying.try_recv(), RelayTryRecv::Batch(1));
    // A publication after the departure selects only the consumer that stays.
    let after = channel
        .broadcast(2)
        .await
        .assured("the staying consumer has room");
    assert_eq!(after, RelayDepartures::default());
    assert_eq!(staying.try_recv(), RelayTryRecv::Batch(2));
    assert_eq!(departing.try_recv(), RelayTryRecv::Closed);
}

#[nervix_primitives::test]
async fn a_publication_that_selected_a_released_consumer_reports_its_departure() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut departing = channel.new_receiver();
    let mut staying = channel.new_receiver();
    channel
        .broadcast(0)
        .await
        .assured("both consumers have room");
    assert_eq!(staying.try_recv(), RelayTryRecv::Batch(0));

    // The departing consumer is at capacity, so the publication waits for its room.
    let publication = channel.broadcast(1);
    tokio::pin!(publication);
    assert!(futures_util::poll!(publication.as_mut()).is_pending());
    assert_eq!(departing.depart_releasing(), vec![0]);
    let delivered = publication.await.assured("the staying consumer has room");
    assert_eq!(delivered, RelayDepartures { released: 1 });
    assert_eq!(staying.try_recv(), RelayTryRecv::Batch(1));
}

#[nervix_primitives::test]
async fn a_consumer_that_leaves_without_releasing_reports_no_departure() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let leaving = channel.new_receiver();
    let mut staying = channel.new_receiver();
    channel
        .broadcast(0)
        .await
        .assured("both consumers have room");
    assert_eq!(staying.try_recv(), RelayTryRecv::Batch(0));
    let publication = channel.broadcast(1);
    tokio::pin!(publication);
    assert!(futures_util::poll!(publication.as_mut()).is_pending());
    drop(leaving);
    let delivered = publication.await.assured("the staying consumer has room");
    assert_eq!(delivered, RelayDepartures::default());
    assert_eq!(staying.try_recv(), RelayTryRecv::Batch(1));
}

#[nervix_primitives::test]
async fn audiences_isolate_dedicated_consumers_and_share_one_common_queue() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let first = channel
        .new_audience()
        .assured("two audiences fit in memory");
    let second = channel
        .new_audience()
        .assured("two audiences fit in memory");
    let mut common = channel.new_receiver();
    let mut left = first.new_receiver();
    let mut right = second.new_receiver();
    first
        .publication()
        .broadcast(11)
        .await
        .assured("all selected queues are empty");
    assert_eq!(left.recv().await, Some(11));
    assert_eq!(right.try_recv(), RelayTryRecv::Empty);

    let publication = second.publication();
    assert_eq!(publication.receivers(), 2);
    let blocked = publication.broadcast(22);
    tokio::pin!(blocked);
    assert!(
        futures_util::poll!(blocked.as_mut()).is_pending(),
        "the common reader retains its one-slot bound across audiences"
    );
    assert_eq!(common.recv().await, Some(11));
    blocked.await.assured("the common reader returned its slot");
    assert_eq!(right.recv().await, Some(22));
    assert_eq!(common.recv().await, Some(22));
    assert_eq!(left.try_recv(), RelayTryRecv::Empty);
}

#[nervix_primitives::test]
async fn an_audience_counts_and_delivers_the_same_registration_snapshot() {
    let channel = RelayBroadcast::with_capacity(capacity(2));
    let audience = channel
        .new_audience()
        .assured("one audience fits in memory");
    let mut first = audience.new_receiver();
    let publication = audience.publication();
    let mut joined = audience.new_receiver();
    let mut common = channel.new_receiver();
    assert_eq!(publication.receivers(), 1);
    publication
        .broadcast(7)
        .await
        .assured("the original receiver has room");
    assert_eq!(first.recv().await, Some(7));
    assert_eq!(joined.try_recv(), RelayTryRecv::Empty);
    assert_eq!(common.try_recv(), RelayTryRecv::Empty);
    assert_eq!(audience.publication().receivers(), 3);
}

#[nervix_primitives::test]
async fn cancelling_a_blocked_audience_returns_its_common_queue_reservation() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let first = channel
        .new_audience()
        .assured("two audiences fit in memory");
    let second = channel
        .new_audience()
        .assured("two audiences fit in memory");
    let mut common = channel.new_receiver();
    let _blocked_consumer = first.new_receiver();
    let _ready_consumer = second.new_receiver();
    first
        .publication()
        .broadcast(1)
        .await
        .assured("the queues start empty");
    assert_eq!(common.recv().await, Some(1));
    {
        let pending = first.publication().broadcast(2);
        tokio::pin!(pending);
        assert!(futures_util::poll!(pending.as_mut()).is_pending());
    }
    assert_eq!(common.try_recv(), RelayTryRecv::Empty);
    let next = second.publication().broadcast(3);
    tokio::pin!(next);
    assert!(
        futures_util::poll!(next.as_mut()).is_ready(),
        "cancellation must return the reservation for the undelivered batch"
    );
    assert_eq!(common.recv().await, Some(3));
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_cancelling_a_partial_audience_admission_wakes_a_sibling_publisher() {
    nervix_model_harness::shuttle::check_dfs(
        || {
            shuttle::future::block_on(async {
                let channel = RelayBroadcast::with_capacity(capacity(1));
                let left = channel
                    .new_audience()
                    .assured("two audiences fit in memory");
                let right = channel
                    .new_audience()
                    .assured("two audiences fit in memory");
                let mut common = channel.new_receiver();
                let _left_consumer = left.new_receiver();
                let _right_consumer = right.new_receiver();
                left.publication()
                    .broadcast(1)
                    .await
                    .assured("the queues start empty");
                assert_eq!(common.recv().await, Some(1));
                let mut held = Box::pin(left.publication().broadcast(2));
                assert!(futures_util::poll!(held.as_mut()).is_pending());
                let (started, observed) = nervix_primitives::sync::oneshot::channel();
                let sibling = nervix_primitives::task::spawn(async move {
                    started
                        .send(())
                        .assured("the cancellation observes the sibling's attempt");
                    right.publication().broadcast(3).await
                });
                observed
                    .await
                    .assured("the sibling starts before the partial admission ends");
                drop(held);
                sibling
                    .await
                    .assured("the sibling task completes")
                    .assured("released admission reaches the sibling");
                assert_eq!(common.recv().await, Some(3));
            });
        },
        Some(128),
    );
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_an_audience_registering_during_parent_shutdown_observes_the_ending() {
    nervix_model_harness::shuttle::check_dfs(
        || {
            shuttle::future::block_on(async {
                let channel = RelayBroadcast::<u8>::with_capacity(capacity(1));
                let audience = channel
                    .new_audience()
                    .assured("one audience fits in memory");
                let closing = nervix_primitives::task::spawn(async move {
                    channel.set_capacity(capacity(2));
                    drop(channel);
                });
                let registering = nervix_primitives::task::spawn(async move {
                    let mut receiver = audience.new_receiver();
                    receiver.recv().await
                });
                closing.await.assured("the parent ends its lifetime");
                assert_eq!(
                    registering
                        .await
                        .assured("the new receiver observes the ending"),
                    None
                );
            });
        },
        Some(128),
    );
}

#[nervix_primitives::test]
async fn a_retained_audience_cannot_reopen_an_ended_publisher() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let audience = channel
        .new_audience()
        .assured("one audience fits in memory");
    let mut queued = audience.new_receiver();
    audience
        .publication()
        .broadcast(9)
        .await
        .assured("the receiver has room");
    drop(channel);
    assert_eq!(queued.recv().await, Some(9));
    assert_eq!(queued.recv().await, None);
    let mut late = audience.new_receiver();
    assert_eq!(late.recv().await, None);
    assert!(audience.publication().broadcast(10).await.is_err());
}

fn capacity(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("test capacities are nonzero")
}

#[nervix_primitives::test]
async fn every_consumer_receives_each_batch_in_publish_order() {
    let channel = RelayBroadcast::with_capacity(capacity(3));
    let mut first = channel.new_receiver();
    let mut second = channel.new_receiver();
    assert_eq!(channel.receiver_count(), 2);

    for value in 1..=3 {
        channel
            .broadcast(value)
            .await
            .expect("both consumers have room");
    }
    assert_eq!(channel.len(), 3);

    for expected in 1..=3 {
        assert_eq!(first.recv().await, Some(expected));
    }
    assert_eq!(
        channel.len(),
        3,
        "the fan-out holds every batch the slower consumer has not taken"
    );
    for expected in 1..=3 {
        assert_eq!(second.recv().await, Some(expected));
    }
    assert_eq!(channel.len(), 0);
}

#[nervix_primitives::test]
async fn a_receiver_only_receives_batches_published_after_it_joins() {
    let channel = RelayBroadcast::with_capacity(capacity(2));
    let mut early = channel.new_receiver();
    channel
        .broadcast(1)
        .await
        .expect("the early consumer has room");
    let mut late = channel.new_receiver();
    channel
        .broadcast(2)
        .await
        .expect("both consumers have room");

    assert_eq!(early.recv().await, Some(1));
    assert_eq!(early.recv().await, Some(2));
    assert_eq!(late.recv().await, Some(2));
    assert_eq!(late.try_recv(), RelayTryRecv::Empty);
}

#[nervix_primitives::test]
async fn publishing_without_consumers_returns_the_batch() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let returned = channel
        .broadcast(7)
        .await
        .expect_err("no consumer can take the batch");
    assert_eq!(returned.batch, 7);

    drop(channel.new_receiver());
    assert_eq!(channel.receiver_count(), 0);
    let returned = channel
        .broadcast(8)
        .await
        .expect_err("the only consumer has left");
    assert_eq!(returned.batch, 8);
}

/// Whoever builds a batch for a publication attaches acknowledgement shares to it, so one that
/// is given up while it waits must not have built it, and leaves the room it had to others.
#[nervix_primitives::test]
async fn a_publication_given_up_while_it_waits_for_room_builds_nothing_and_keeps_no_room() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut full = channel.new_receiver();
    let mut empty = channel.new_receiver();
    channel
        .broadcast(1)
        .await
        .assured("both consumers have room");
    assert_eq!(empty.try_recv(), RelayTryRecv::Batch(1));

    let mut built = false;
    {
        let publication = channel.publication().broadcast_with(|| {
            built = true;
            2
        });
        tokio::pin!(publication);
        assert!(futures_util::poll!(publication.as_mut()).is_pending());
    }
    assert!(
        !built,
        "the batch is built only once every consumer has room"
    );

    assert_eq!(full.try_recv(), RelayTryRecv::Batch(1));
    channel
        .broadcast(3)
        .await
        .assured("both consumers have their room again");
    assert_eq!(full.try_recv(), RelayTryRecv::Batch(3));
    assert_eq!(empty.try_recv(), RelayTryRecv::Batch(3));
}

#[nervix_primitives::test]
async fn dropping_the_fanout_closes_receivers_after_they_drain() {
    let channel = RelayBroadcast::with_capacity(capacity(2));
    let mut receiver = channel.new_receiver();
    channel.broadcast(1).await.expect("the consumer has room");
    drop(channel);

    assert_eq!(receiver.recv().await, Some(1));
    assert_eq!(receiver.recv().await, None);
    assert_eq!(receiver.try_recv(), RelayTryRecv::Closed);
}

#[nervix_primitives::test]
async fn closing_receivers_ends_them_after_they_drain_and_releases_their_publisher() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut closed = channel.new_receiver();
    channel.broadcast(1).await.expect("the consumer has room");

    // The consumer is at capacity, so this publisher waits on it until it is closed.
    let publishing = channel.broadcast(2);
    tokio::pin!(publishing);
    assert!(
        futures_util::poll!(publishing.as_mut()).is_pending(),
        "a full consumer holds its publisher"
    );
    channel.close_receivers();
    let returned = publishing
        .await
        .expect_err("the only consumer was closed, so none is left to take the batch");
    assert_eq!(returned.batch, 2);

    assert_eq!(closed.recv().await, Some(1));
    assert_eq!(closed.recv().await, None);

    let mut joined_later = channel.new_receiver();
    channel
        .broadcast(3)
        .await
        .expect("a consumer registered after the close has room");
    assert_eq!(joined_later.recv().await, Some(3));
    assert_eq!(closed.try_recv(), RelayTryRecv::Closed);
}

#[nervix_primitives::test]
async fn waiting_for_room_keeps_none_of_the_room_it_waited_for() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut receiver = channel.new_receiver();
    channel.broadcast(1).await.expect("the consumer has room");

    let waiting = channel.publication().wait_for_room();
    tokio::pin!(waiting);
    assert!(
        futures_util::poll!(waiting.as_mut()).is_pending(),
        "a consumer at capacity holds the wait"
    );
    assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(1));
    waiting.await;
    assert_eq!(channel.len(), 0, "the wait gave back the room it found");

    let delivered = match channel.publication().try_broadcast_with(|| 2) {
        Ok(departures) => departures,
        Err(RelayTryBroadcast::Full) => panic!("the wait kept the room it found"),
        Err(RelayTryBroadcast::Closed(_)) => panic!("the consumer is still registered"),
    };
    assert_eq!(delivered, RelayDepartures::default());
    assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(2));
}

#[nervix_primitives::test]
async fn an_attempt_that_finds_a_consumer_full_builds_nothing_and_gives_its_room_back() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut first = channel.new_receiver();
    let mut second = channel.new_receiver();
    channel
        .broadcast(1)
        .await
        .expect("both consumers have room");
    assert_eq!(first.try_recv(), RelayTryRecv::Batch(1));

    // The first consumer has room again and the second is still at capacity.
    let mut built = false;
    let attempt = channel.publication().try_broadcast_with(|| {
        built = true;
        2
    });
    assert!(
        matches!(attempt, Err(RelayTryBroadcast::Full)),
        "a consumer at capacity holds the attempt back"
    );
    assert!(!built, "an attempt that delivered nothing built a batch");
    assert_eq!(first.try_recv(), RelayTryRecv::Empty);

    // The attempt gave back the room it reserved on the first consumer, so once the second
    // takes its batch the next attempt reaches both.
    assert_eq!(second.try_recv(), RelayTryRecv::Batch(1));
    let delivered = match channel.publication().try_broadcast_with(|| 3) {
        Ok(departures) => departures,
        Err(RelayTryBroadcast::Full) => panic!("the earlier attempt kept the room it reserved"),
        Err(RelayTryBroadcast::Closed(_)) => panic!("both consumers are still registered"),
    };
    assert_eq!(delivered, RelayDepartures::default());
    assert_eq!(first.try_recv(), RelayTryRecv::Batch(3));
    assert_eq!(second.try_recv(), RelayTryRecv::Batch(3));
}

#[nervix_primitives::test]
async fn an_attempt_that_never_waits_skips_a_closed_consumer_as_a_waiting_publication_does() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut closed = channel.new_receiver();
    channel.broadcast(1).await.expect("the consumer has room");
    // The closed consumer keeps the batch it has not taken, so it stays at capacity.
    channel.close_receivers();

    let waiting = channel.publication().wait_for_room();
    tokio::pin!(waiting);
    assert!(
        futures_util::poll!(waiting.as_mut()).is_ready(),
        "a closed consumer's backlog holds the wait"
    );
    match channel.publication().try_broadcast_with(|| 2) {
        Err(RelayTryBroadcast::Closed(returned)) => assert_eq!(returned.batch, 2),
        Err(RelayTryBroadcast::Full) => {
            panic!("a closed consumer at capacity held the attempt back")
        }
        Ok(_) => panic!("no open consumer was registered to take the batch"),
    }

    // A consumer registered afterwards takes the next batch, beside the closed one.
    let mut joined_later = channel.new_receiver();
    match channel.publication().try_broadcast_with(|| 3) {
        Ok(departures) => assert_eq!(departures, RelayDepartures::default()),
        Err(RelayTryBroadcast::Full) => {
            panic!("a closed consumer at capacity held the attempt back")
        }
        Err(RelayTryBroadcast::Closed(_)) => {
            panic!("the consumer registered after the close was left out")
        }
    }
    assert_eq!(joined_later.try_recv(), RelayTryRecv::Batch(3));
    assert_eq!(closed.recv().await, Some(1));
    assert_eq!(closed.recv().await, None);
}

#[nervix_primitives::test]
async fn shrinking_capacity_preserves_buffered_batches() {
    let channel = RelayBroadcast::with_capacity(capacity(3));
    let mut receiver = channel.new_receiver();
    for value in 1..=3 {
        channel
            .broadcast(value)
            .await
            .expect("the consumer has room");
    }

    channel.set_capacity(capacity(1));
    assert_eq!(channel.capacity(), 1);
    assert_eq!(channel.len(), 3);

    for expected in 1..=3 {
        assert_eq!(receiver.recv().await, Some(expected));
    }
    assert_eq!(channel.len(), 0);
}

#[nervix_primitives::test]
async fn pre_acquired_turns_deliver_in_turn_order_while_consumer_is_full_or_open() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut receiver = channel.new_receiver();

    // Fill the single slot with batch 0.
    channel.broadcast(0).await.assured("consumer has room");

    // Take two turns before either publication reaches the queue (as two owners confirmed
    // before and after a relay move do).
    let first_turn = channel.take_turn();
    let second_turn = channel.take_turn();

    // Free the slot, then poll the later turn first: it must wait for the earlier turn even
    // though the consumer now has room.
    assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(0));
    let third_pub = channel.broadcast(3);
    tokio::pin!(third_pub);
    {
        let second_pub = channel
            .publication()
            .broadcast_with_turn(Some(&second_turn), || 2);
        tokio::pin!(second_pub);
        assert!(
            futures_util::poll!(second_pub.as_mut()).is_pending(),
            "a later turn must wait for an earlier turn even when the queue has room"
        );

        // An unconfirmed local broadcast racing behind both turns also waits.
        assert!(futures_util::poll!(third_pub.as_mut()).is_pending());

        // Deliver the earlier turn and release it.
        channel
            .publication()
            .broadcast_with_turn(Some(&first_turn), || 1)
            .await
            .assured("the first turn enters the free slot");
        drop(first_turn);

        assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(1));
        second_pub
            .await
            .assured("the second turn enters once the first finishes and room opens");
    }
    drop(second_turn);

    assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(2));
    third_pub
        .await
        .assured("the local broadcast enters after both earlier turns");
    assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(3));
}

#[nervix_primitives::test]
async fn dropping_an_earlier_turn_wakes_and_admits_the_next_turn() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let mut receiver = channel.new_receiver();

    let abandoned = channel.take_turn();
    let follower = channel.take_turn();
    {
        let delivery = channel
            .publication()
            .broadcast_with_turn(Some(&follower), || 42);
        tokio::pin!(delivery);
        assert!(futures_util::poll!(delivery.as_mut()).is_pending());

        drop(abandoned);
        delivery
            .await
            .assured("dropping the earlier turn unblocks the follower");
    }
    drop(follower);
    assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(42));
}

#[nervix_primitives::test]
async fn audience_turns_do_not_block_unrelated_audiences_on_dedicated_consumers() {
    let channel = RelayBroadcast::with_capacity(capacity(1));
    let audience_a = channel.new_audience().assured("first audience");
    let audience_b = channel.new_audience().assured("second audience");
    let mut dedicated_a = audience_a.new_receiver();
    let mut dedicated_b = audience_b.new_receiver();

    let held_a = audience_a.take_turn();
    let turn_b = audience_b.take_turn();
    audience_b
        .publication()
        .broadcast_with_turn(Some(&turn_b), || 200)
        .await
        .assured("audience B is not blocked by an active turn on unrelated audience A");
    drop(turn_b);
    assert_eq!(dedicated_b.try_recv(), RelayTryRecv::Batch(200));

    audience_a
        .publication()
        .broadcast_with_turn(Some(&held_a), || 100)
        .await
        .assured("audience A delivers when ready");
    drop(held_a);
    assert_eq!(dedicated_a.try_recv(), RelayTryRecv::Batch(100));
}
