//! The room of a node's staging area, in blocks: who holds it, who was promised it, and whom the
//! area gives it next once it is full. A request that finds no room waits, holding nothing.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The area's blocks, the order in which waiting requests are given room, the promises
//!   claims make, and the copies kept only while nobody needs their room.
//! - **Depends on.** The primitive synchronization boundary.
//! - **Must not know.** Files, checkpoints, archives, what a block's size is, or why a request
//!   needs room.
//!
//! The area serves two kinds of holder.
//!
//! - A **file** takes all of its room at once, holding nothing before it, and needs no more until
//!   it is dropped. It ends by itself, so waiting for one is always short.
//! - A **claim** belongs to an operation that needs room more than once, such as a backup that
//!   keeps what every node captured. It is promised all of it before the operation begins, and the
//!   operation turns the promise into held room when it is about to write. What it was promised and
//!   does not hold yet is lent to files, which give it back by ending. An operation that is about to
//!   write while it holds something others wait for calls its room in first.
//!
//! Together these keep the area from standing still. Nobody waits for room while it holds part of
//! the area, with two exceptions that always end. An operation may wait for room it was promised,
//! which only files can be using. And one operation at a time may learn what it needs only after it
//! began, as a restore does from the archive it receives: every other claim is whole and ends, so
//! the one that waits is given the rest next.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

mod ledger;
mod refusal;
mod room;

pub use refusal::RoomRefusal;
pub use room::{HeldRoom, KeptRoom, RoomClaim, StagingRoom};
