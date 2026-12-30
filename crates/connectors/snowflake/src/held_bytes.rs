//! A sum of the bytes that things in memory take.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Adding up lists, texts and nodes, so that all of them can be charged at once.
//! - **Depends on.** The sizes of types.
//! - **Must not know.** What it counts, or who charges the sum.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the sum of what is charged together")
)]

use std::mem::size_of;

use arch_into::ArchInto as _;
use meticulous::OptionExt as _;

/// How many times the room of its items a list takes that is filled one by one. It doubles its room
/// when it is full, and keeps the former room until its items have moved.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a Vec grows by doubling, so two copies hold three times it"
    )
)]
pub(crate) const GROWTH: usize = 3;
/// How many items a list has room for once it holds the first one.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "a Vec of items below a KiB starts with room for four")
)]
const FIRST_ROOM: usize = 4;
/// Why no sum here passes what 64 bits count.
const COUNTED: &str = "what is counted is held in memory, or is a small multiple of what is";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HeldBytes(u64);

impl HeldBytes {
    /// Adds `count` things of `bytes` bytes each.
    pub(crate) fn add(&mut self, count: usize, bytes: usize) {
        let added = count.checked_mul(bytes).assured(COUNTED);
        self.include(added.arch_into());
    }

    /// Adds bytes that were counted elsewhere.
    pub(crate) fn include(&mut self, bytes: u64) {
        self.0 = self.0.checked_add(bytes).assured(COUNTED);
    }

    /// Adds the items of `list` and the room it keeps for more, but nothing its items hold.
    pub(crate) fn list<T>(&mut self, list: &Vec<T>) {
        self.add(list.capacity(), size_of::<T>());
    }

    /// Adds a list of `count` items that is filled one by one, but nothing its items hold.
    pub(crate) fn grown<T>(&mut self, count: usize) {
        let items = count.checked_mul(GROWTH).assured(COUNTED);
        self.add(items.max(FIRST_ROOM), size_of::<T>());
    }

    pub(crate) fn text(&mut self, text: &String) {
        self.add(text.capacity(), 1);
    }

    pub(crate) fn total(self) -> u64 {
        self.0
    }
}
