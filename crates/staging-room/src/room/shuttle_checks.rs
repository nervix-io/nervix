//! Waiting for staging room under every explored schedule.
//!
//! Layer: test harness.
//! - **Owns.** That no request is lost between its registration, its grant and its withdrawal, and
//!   that a copy given up always gives its room.
//! - **Depends on.** The public room and the Shuttle harness.
//! - **Must not know.** The ledger's bookkeeping.

use std::{future::Future, num::NonZeroU64};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{runtime::Builder, sync::Arc, task::spawn};

use crate::{HeldRoom, KeptRoom, StagingRoom};

fn check<F, Fut>(scenario: F)
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = ()>,
{
    check_random_and_pct(move || {
        Builder::new_current_thread()
            .build()
            .assured("Shuttle can create a current-thread runtime")
            .block_on(scenario());
    });
}

fn blocks(count: u64) -> NonZeroU64 {
    NonZeroU64::new(count).assured("the modeled size is positive")
}

struct Copy {
    room: HeldRoom,
}

#[test]
fn shuttle_a_withdrawn_wait_racing_its_grant_leaves_the_room_to_the_next() {
    check(|| async {
        let room = StagingRoom::new(blocks(1));
        let held = room.file(blocks(1)).await.assured("the area is empty");
        let waiting_room = room.clone();
        let withdrawn = spawn(async move {
            nervix_primitives::select! {
                biased;
                given = waiting_room.file(blocks(1)) => drop(given),
                () = nervix_primitives::task::yield_now() => {}
            }
        });
        let next_room = room.clone();
        let next = spawn(async move {
            next_room
                .file(blocks(1))
                .await
                .assured("one block is possible");
        });
        drop(held);
        withdrawn.await.assured("the withdrawn task ended");
        next.await.assured("the next request was given the room");
        assert!(
            room.file_now(blocks(1))
                .assured("one block is possible")
                .is_some(),
            "everyone gave the room back"
        );
    });
}

#[test]
fn shuttle_a_copy_kept_while_someone_waits_gives_its_room_to_them() {
    check(|| async {
        let room = StagingRoom::new(blocks(1));
        let written = Arc::new(Copy {
            room: room.file(blocks(1)).await.assured("the area is empty"),
        });
        let waiting_room = room.clone();
        let waiting = spawn(async move {
            waiting_room
                .file(blocks(1))
                .await
                .assured("one block is possible");
        });
        let kept = KeptRoom::keep(written.clone(), &written.room);
        let reader = kept.get();
        drop(written);
        drop(reader);
        // The copy's owner lives on. Only the wait makes it give the copy up.
        waiting.await.assured("the copy gave its room");
        drop(kept);
    });
}

#[test]
fn shuttle_copies_given_up_from_two_sides_are_all_dropped() {
    check(|| async {
        let room = StagingRoom::new(blocks(2));
        let mut kept = Vec::new();
        for _ in 0..2 {
            let written = Arc::new(Copy {
                room: room.file(blocks(1)).await.assured("the area has room"),
            });
            kept.push(KeptRoom::keep(written.clone(), &written.room));
        }
        let mut waiting = Vec::new();
        for _ in 0..2 {
            let room = room.clone();
            waiting.push(spawn(async move {
                room.file(blocks(1)).await.assured("one block is possible")
            }));
        }
        let mut given = Vec::new();
        for waiter in waiting {
            given.push(waiter.await.assured("each waiter was given a copy's room"));
        }
        assert_eq!(given.len(), 2);
        assert!(kept.iter().all(|copy| copy.get().is_none()));
    });
}

#[test]
fn shuttle_promises_are_held_once_their_borrower_ends_and_a_new_one_once_they_end() {
    check(|| async {
        let room = StagingRoom::new(blocks(3));
        let restore = room.claim(blocks(1)).await.assured("the area is empty");
        let backup = room.claim(blocks(2)).await.assured("it fits beside it");
        let borrowed = room.file(blocks(3)).await.assured("promises are lent");
        let borrower = spawn(async move { drop(borrowed) });
        let writing = spawn(async move {
            let archive = backup.hold(blocks(2)).await.assured("it was promised");
            drop(backup);
            drop(archive);
        });
        let next_room = room.clone();
        let next = spawn(async move {
            next_room
                .claim(blocks(3))
                .await
                .assured("the whole area is possible")
        });
        let archive = restore.hold(blocks(1)).await.assured("it was promised");
        borrower.await.assured("the borrower ended");
        writing.await.assured("the backup ended");
        drop(restore);
        drop(archive);
        let next = next.await.assured("the next operation was promised it all");
        assert_eq!(next.left(), 3);
    });
}

#[test]
fn shuttle_a_claim_called_in_beside_borrowers_holds_its_room_without_waiting() {
    check(|| async {
        let room = StagingRoom::new(blocks(2));
        let claim = room.claim(blocks(2)).await.assured("the area is empty");
        let borrowed = room.file(blocks(1)).await.assured("promises are lent");
        let borrower = spawn(async move { drop(borrowed) });
        let next_room = room.clone();
        let next = spawn(async move {
            let borrowed = next_room
                .file(blocks(1))
                .await
                .assured("one block is possible");
            drop(borrowed);
        });
        claim.call_in().await;
        for _ in 0..2 {
            let scratch = claim
                .hold_now(blocks(2))
                .assured("the claim has both blocks")
                .assured("nobody else is given room that was called in");
            drop(scratch);
        }
        claim.lend();
        borrower.await.assured("the borrower ended");
        next.await.assured("the next file was given the lent room");
        drop(claim);
    });
}
