//! What a user of a staging area sees.
//!
//! Layer: test harness.
//! - **Owns.** The outcomes of waiting, withdrawing, promising and keeping.
//! - **Depends on.** The public room.
//! - **Must not know.** The ledger's bookkeeping.

use std::{
    future::{Future, poll_fn},
    num::NonZeroU64,
    pin::Pin,
    task::Poll,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::sync::Arc;

use crate::{HeldRoom, KeptRoom, RoomRefusal, StagingRoom};

fn blocks(count: u64) -> NonZeroU64 {
    NonZeroU64::new(count).assured("the test names a positive size")
}

fn area(count: u64) -> StagingRoom {
    StagingRoom::new(blocks(count))
}

async fn once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(future.as_mut().poll(context))).await
}

/// A copy that owns its room, as a staged file does.
#[derive(Debug)]
struct Copy {
    room: HeldRoom,
}

async fn copy(room: &StagingRoom, count: u64) -> Arc<Copy> {
    Arc::new(Copy {
        room: room.file(blocks(count)).await.assured("the copy fits"),
    })
}

#[nervix_primitives::test]
async fn a_full_area_makes_a_file_wait_and_dropping_the_wait_withdraws_it() {
    let room = area(2);
    let held = room.file(blocks(2)).await.assured("the area is empty");
    let mut withdrawn = Box::pin(room.file(blocks(2)));
    assert!(once(withdrawn.as_mut()).await.is_pending());
    let mut waiting = Box::pin(room.file(blocks(1)));
    assert!(once(waiting.as_mut()).await.is_pending());

    drop(withdrawn);
    held.shrink_to(blocks(1));
    let given = waiting.await.assured("one block was given back");
    assert_eq!(given.blocks(), 1);
    assert_eq!(held.blocks(), 1);
}

#[nervix_primitives::test]
async fn room_taken_at_once_is_refused_nothing_but_time() {
    let room = area(2);
    let held = room.file(blocks(1)).await.assured("the area is empty");
    assert!(
        room.file_now(blocks(2))
            .assured("the size is possible")
            .is_none()
    );
    let refused = room
        .file_now(blocks(3))
        .expect_err("no wait could make room for it");
    assert_eq!(
        *refused.current_context(),
        RoomRefusal::LargerThanArea { asked: 3, area: 2 }
    );
    drop(held);
    let whole = room.file_now(blocks(2)).assured("the size is possible");
    assert_eq!(whole.assured("the area is empty again").blocks(), 2);
}

#[nervix_primitives::test]
async fn a_kept_copy_is_dropped_for_whoever_needs_its_room_at_once() {
    let room = area(3);
    let first = copy(&room, 1).await;
    let kept_first = KeptRoom::keep(first.clone(), &first.room);
    drop(first);
    let second = copy(&room, 1).await;
    let kept_second = KeptRoom::keep(second.clone(), &second.room);
    drop(second);

    let taken = room
        .file_now(blocks(2))
        .assured("the size is possible")
        .assured("a copy nobody reads gives its room at once");
    assert!(kept_first.get().is_none(), "the oldest copy went first");
    assert!(kept_second.get().is_some(), "one copy was enough");
    drop(taken);
}

#[nervix_primitives::test]
async fn a_kept_copy_gives_its_room_once_its_last_reader_ends() {
    let room = area(1);
    let written = copy(&room, 1).await;
    let kept = KeptRoom::keep(written.clone(), &written.room);
    drop(written);
    let reader = kept.get().assured("nobody needed its room yet");

    let mut waiting = Box::pin(room.file(blocks(1)));
    assert!(once(waiting.as_mut()).await.is_pending());
    assert!(kept.get().is_none(), "a new reader finds no copy");
    drop(reader);
    waiting.await.assured("the last reader gave the room back");
}

/// Each request here needs a copy of its own given up, and each copy given up lets the next
/// request go on. A thread's stack does not grow with their number.
#[nervix_primitives::test]
async fn any_number_of_copies_is_dropped_one_after_another() {
    const COPIES: u64 = 20_000;
    let room = area(COPIES);
    let mut kept = Vec::new();
    for _ in 0..COPIES {
        let written = copy(&room, 1).await;
        kept.push(KeptRoom::keep(written.clone(), &written.room));
    }
    let whole = room
        .file_now(blocks(COPIES))
        .assured("the size is possible")
        .assured("every copy is dropped for it");
    assert!(kept.iter().all(|copy| copy.get().is_none()));
    drop(whole);
}

#[nervix_primitives::test]
async fn an_operation_grows_a_file_of_its_claim_until_the_area_is_full() {
    let room = area(3);
    let claim = room
        .claim_now(blocks(1))
        .assured("the size is possible")
        .assured("the area is empty");
    let file = claim.hold(blocks(1)).await.assured("it was promised");
    assert!(claim.grow_now(&file, blocks(1)));
    assert_eq!((file.blocks(), claim.promised(), claim.left()), (2, 2, 0));
    assert!(!claim.grow_now(&file, blocks(2)), "one block is left");
    assert_eq!((file.blocks(), claim.promised()), (2, 2));

    let next = claim
        .hold_more_now(blocks(1))
        .assured("the last block is free for another file");
    assert_eq!((next.blocks(), claim.promised(), claim.left()), (1, 3, 0));
    assert!(claim.hold_more_now(blocks(1)).is_none(), "the area is full");
    assert_eq!(claim.promised(), 3);
    drop(next);

    drop(claim);
    assert!(
        room.claim_now(blocks(2))
            .assured("the size is possible")
            .is_none(),
        "the file outlives its operation"
    );
    drop(file);
    assert!(
        room.claim_now(blocks(3))
            .assured("the size is possible")
            .is_some()
    );
}

/// A file that ended leaves its room to its operation, whose next file takes it although somebody
/// else waits for a promise by then.
#[nervix_primitives::test]
async fn an_operation_uses_what_its_ended_files_left_before_it_asks_for_more() {
    let room = area(4);
    let claim = room
        .claim_now(blocks(2))
        .assured("the size is possible")
        .assured("the area is empty");
    let ended = claim.hold(blocks(2)).await.assured("it was promised");
    let mut waiting = Box::pin(room.claim(blocks(3)));
    assert!(once(waiting.as_mut()).await.is_pending());
    drop(ended);

    let next = claim
        .hold_more_now(blocks(1))
        .assured("the operation has two blocks left");
    assert!(claim.grow_now(&next, blocks(1)));
    assert_eq!((next.blocks(), claim.promised(), claim.left()), (2, 2, 0));
    assert!(
        !claim.grow_now(&next, blocks(1)),
        "more would pass over the claim that waits"
    );
    assert_eq!((next.blocks(), claim.promised()), (2, 2));
    drop((next, claim));
    waiting.await.assured("the first operation ended");
}

/// A file of a claim grows behind whoever borrowed the room, and past the promise only when the
/// area can promise more.
#[nervix_primitives::test]
async fn a_file_grows_once_the_room_its_claim_was_promised_is_given_back() {
    let room = area(4);
    let claim = room
        .claim_now(blocks(2))
        .assured("the size is possible")
        .assured("the area is empty");
    let volume = claim
        .hold_now(blocks(1))
        .assured("the claim has two blocks")
        .assured("the area is empty");
    let borrower = room.file(blocks(3)).await.assured("one block is lent");
    let mut growing = Box::pin(claim.grow(&volume, blocks(2)));
    assert!(once(growing.as_mut()).await.is_pending());
    drop(borrower);
    assert!(growing.await, "the area had one more block to promise");
    assert_eq!((volume.blocks(), claim.promised()), (3, 3));

    let withdrawn = claim.grow(&volume, blocks(1));
    drop(withdrawn);
    assert!(!claim.grow(&volume, blocks(2)).await);
    assert_eq!((volume.blocks(), claim.promised()), (3, 3));
    drop(volume);
    drop(claim);
    let whole = room.file(blocks(4)).await;
    assert!(whole.is_ok(), "the claim's file gave back everything");
}

/// An operation about to hold something others wait for calls its room in first: whoever borrowed
/// it ends, nobody borrows it again, and each of its files is given its room at once.
#[nervix_primitives::test]
async fn an_operation_that_called_its_room_in_is_given_it_without_waiting() {
    let room = area(3);
    let claim = room
        .claim_now(blocks(2))
        .assured("the size is possible")
        .assured("the area is empty");
    let borrower = room.file(blocks(2)).await.assured("one block is lent");
    let mut called = Box::pin(claim.call_in());
    assert!(once(called.as_mut()).await.is_pending());
    drop(borrower);
    called.await;

    let mut waiting = Box::pin(room.file(blocks(2)));
    assert!(once(waiting.as_mut()).await.is_pending());
    let scratch = claim
        .hold_now(blocks(2))
        .assured("the claim has two blocks")
        .assured("they were called in");
    drop(scratch);
    assert!(once(waiting.as_mut()).await.is_pending());
    let volume = claim
        .hold_now(blocks(1))
        .assured("the claim has two blocks")
        .assured("what its file gave back is still its own");
    claim.lend();
    drop(claim);
    waiting.await.assured("the rest of the promise is over");
    drop(volume);
}

#[nervix_primitives::test]
async fn waiters_counts_only_requests_that_park_for_room() {
    let room = area(1);
    let waiters = room.waiters();
    assert_eq!(*waiters.borrow(), 0);

    let held = room.file(blocks(1)).await.assured("the area is empty");
    assert_eq!(
        *waiters.borrow(),
        0,
        "an immediately granted request never parks"
    );
    assert!(
        room.file_now(blocks(1))
            .assured("one block is possible")
            .is_none()
    );
    assert_eq!(
        *waiters.borrow(),
        0,
        "a non-waiting probe never counts as a parked waiter"
    );

    let mut withdrawn = Box::pin(room.file(blocks(1)));
    assert!(once(withdrawn.as_mut()).await.is_pending());
    assert_eq!(*waiters.borrow(), 1);
    drop(withdrawn);
    assert_eq!(
        *waiters.borrow(),
        0,
        "withdrawing a parked wait decrements the count"
    );

    let mut waiting = Box::pin(room.file(blocks(1)));
    assert!(once(waiting.as_mut()).await.is_pending());
    assert_eq!(*waiters.borrow(), 1);
    drop(held);
    let given = waiting.await.assured("the room became free");
    assert_eq!(
        *waiters.borrow(),
        0,
        "granting a parked wait decrements the count"
    );
    drop(given);
}
