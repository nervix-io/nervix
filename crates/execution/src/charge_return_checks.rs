//! Shuttle checks of the charge that bytes with an owner hand back, over its production owner.
//!
//! Layer: test harness.
//! - **Owns.** The interleavings of the last handle of such bytes dropping on another task, the
//!   owner dropping its own and waiting for the charge, the owner giving up its wait, and another
//!   waiter of the class queueing for the bytes the class frees.
//! - **Depends on.** The executor's memory budgets, charged bytes and the model harness.
//! - **Must not know.** What the bytes carry, or which transport holds them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the owner checks declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "Shuttle owner check harness")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_random_and_pct;

use crate::{ChargedBytes, DataKind, Executor};

/// The room the owner's bytes are charged for, more than the bytes themselves.
const ROOM_BYTES: u64 = 64;

/// The bytes written into the room.
const WRITTEN: usize = 16;

fn data_total(executor: &Executor) -> u64 {
    executor.snapshot().data.total_bytes
}

fn transfer_ceiling(executor: &Executor) -> u64 {
    executor
        .data_limits()
        .ceiling(DataKind::Transfer)
        .assured("the default data limits fit in u64")
}

/// An executor whose transfer room other work fills, but for `ROOM_BYTES` the owner takes.
fn full_transfer_room(executor: &Executor) -> crate::Reservation {
    let capacity = transfer_ceiling(executor);
    executor
        .try_reserve(DataKind::Transfer, capacity - ROOM_BYTES)
        .assured("an idle total takes all but the owner's room")
}

fn room_comes_back_to_its_owner_invariant() {
    shuttle::future::block_on(async {
        let executor = Executor::default();
        let others = full_transfer_room(&executor);
        let room = executor
            .try_reserve(DataKind::Transfer, ROOM_BYTES)
            .assured("the total keeps the owner's room free");
        let (bytes, returning) = ChargedBytes::from_owned_returning(vec![7; WRITTEN], room);

        // Another waiter of the same kind would take the room if it returned to the total.
        let waiter_executor = executor.clone();
        let waiter = nervix_primitives::task::spawn(async move {
            waiter_executor
                .reserve(DataKind::Transfer, ROOM_BYTES)
                .await
        });
        // The transport lets go of the bytes it sent on its own task.
        let sent = bytes.clone();
        let transport = nervix_primitives::task::spawn(async move {
            drop(sent);
        });
        drop(bytes);
        let room = returning.returned().await;
        assert_eq!(
            room.bytes(),
            ROOM_BYTES,
            "the whole room comes back, the part beyond the bytes included"
        );
        transport.await.assured("the transport's task is joined");
        assert_eq!(
            data_total(&executor),
            transfer_ceiling(&executor),
            "the total never got the room back while its owner waited for it"
        );
        drop(room);
        let taken = waiter
            .await
            .assured("the waiter's task is joined")
            .assured("the waiter takes the room once its owner gives it back");
        assert_eq!(taken.bytes(), ROOM_BYTES);
        drop(taken);
        drop(others);
        assert_eq!(data_total(&executor), 0, "every charge returned once");
    });
}

/// Bytes whose charge has an owner hand all of it back to the owner once their last handle drops,
/// whichever task drops it and whenever the owner starts waiting, and the total gives none of it
/// to another waiter meanwhile.
#[test]
fn shuttle_a_room_comes_back_to_its_owner_and_never_to_another_waiter_of_its_class() {
    check_random_and_pct(room_comes_back_to_its_owner_invariant);
}

fn abandoned_room_goes_back_to_the_class_invariant() {
    shuttle::future::block_on(async {
        let executor = Executor::default();
        let others = full_transfer_room(&executor);
        let room = executor
            .try_reserve(DataKind::Transfer, ROOM_BYTES)
            .assured("the total keeps the owner's room free");
        let (bytes, returning) = ChargedBytes::from_owned_returning(vec![7; WRITTEN], room);

        let waiter_executor = executor.clone();
        let waiter = nervix_primitives::task::spawn(async move {
            waiter_executor
                .reserve(DataKind::Transfer, ROOM_BYTES)
                .await
        });
        // The owner gives up its wait while the transport drops the last handle.
        let owner = nervix_primitives::task::spawn(async move {
            drop(returning);
        });
        drop(bytes);
        owner.await.assured("the owner's task is joined");
        let taken = waiter
            .await
            .assured("the waiter's task is joined")
            .assured("the total gets the room once nothing holds the bytes and no owner waits");
        assert_eq!(taken.bytes(), ROOM_BYTES);
        drop(taken);
        drop(others);
        assert_eq!(data_total(&executor), 0, "every charge returned once");
    });
}

/// An owner that gives up waiting for its room, while the last handle of the bytes drops, leaves
/// the room to its class exactly once.
#[test]
fn shuttle_an_owner_that_gives_up_its_wait_leaves_the_room_to_its_class_once() {
    check_random_and_pct(abandoned_room_goes_back_to_the_class_invariant);
}
