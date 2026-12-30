//! The arithmetic every decision about staging room rests on.

use std::num::NonZeroU64;

use meticulous::OptionExt as _;

/// What an area has given out, in blocks.
///
/// Files never hold more than the area has, and neither do the promises, which count what the
/// files of claims hold. So whatever files borrow of a promise, the promise can be kept once they
/// end. Room a claim keeps free counts as held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Totals {
    area: u64,
    /// What files hold, those of claims included, and what claims keep free.
    held: u64,
    /// What claims are promised, what their files hold included.
    promised: u64,
    /// The part of `held` that copies hold which are kept only while nobody needs their room.
    kept: u64,
    /// The part of `held` that copies already given up hold until their last reader ends.
    leaving: u64,
}

impl Totals {
    pub(super) fn of(area: NonZeroU64) -> Self {
        Self {
            area: area.get(),
            held: 0,
            promised: 0,
            kept: 0,
            leaving: 0,
        }
    }

    pub(super) fn area(&self) -> u64 {
        self.area
    }

    /// What nobody holds.
    fn free(&self) -> u64 {
        self.area
            .checked_sub(self.held)
            .assured("files hold no more than the area has")
    }

    /// What nobody was promised.
    fn unpromised(&self) -> u64 {
        self.area
            .checked_sub(self.promised)
            .assured("claims are promised no more than the area has")
    }

    /// What nobody holds once the copies already given up have left.
    fn soon_free(&self) -> u64 {
        self.free()
            .checked_add(self.leaving)
            .assured("a copy given up holds room of the area until it leaves")
    }

    /// Whether `blocks` fit beside everything that is held now.
    pub(super) fn fits(&self, blocks: u64) -> bool {
        blocks <= self.free()
    }

    /// Whether `blocks` would fit once every kept copy left.
    pub(super) fn fits_without_kept(&self, blocks: u64) -> bool {
        let room = self
            .soon_free()
            .checked_add(self.kept)
            .assured("a kept copy holds room of the area");
        blocks <= room
    }

    /// Whether another kept copy has to be given up before `blocks` fit, and one is left to give.
    pub(super) fn needs_a_kept_copy(&self, blocks: u64) -> bool {
        self.kept > 0 && blocks > self.soon_free()
    }

    /// Whether `blocks` will fit once every file that belongs to no claim has ended, however long
    /// the claims last.
    pub(super) fn certain(&self, blocks: u64) -> bool {
        blocks <= self.unpromised()
    }

    /// Whether the area can promise `blocks` more and still be certain to fit a file of `waiting`.
    pub(super) fn can_promise(&self, blocks: u64, waiting: u64) -> bool {
        match blocks.checked_add(waiting) {
            Some(both) => both <= self.unpromised(),
            None => false,
        }
    }

    pub(super) fn hold(&mut self, blocks: u64) {
        self.held = self
            .held
            .checked_add(blocks)
            .assured("a file is given room only when it fits");
    }

    pub(super) fn release(&mut self, blocks: u64) {
        self.held = self
            .held
            .checked_sub(blocks)
            .assured("a file gives back only what it was given");
    }

    pub(super) fn promise(&mut self, blocks: u64) {
        self.promised = self
            .promised
            .checked_add(blocks)
            .assured("a claim is granted only when the area can promise it");
    }

    pub(super) fn withdraw_promise(&mut self, blocks: u64) {
        self.promised = self
            .promised
            .checked_sub(blocks)
            .assured("a claim gives back only what it was promised");
    }

    /// A file's `blocks` are kept only while nobody needs them.
    pub(super) fn kept(&mut self, blocks: u64) {
        self.kept = self
            .kept
            .checked_add(blocks)
            .assured("a kept copy holds room of the area");
    }

    /// A kept copy's `blocks` were released before anybody needed them.
    pub(super) fn no_longer_kept(&mut self, blocks: u64) {
        self.kept = self
            .kept
            .checked_sub(blocks)
            .assured("a kept copy was counted when it was kept");
    }

    /// Somebody needs the `blocks` of a kept copy, which leaves with its last reader.
    pub(super) fn gave_up(&mut self, blocks: u64) {
        self.no_longer_kept(blocks);
        self.leaving = self
            .leaving
            .checked_add(blocks)
            .assured("a copy given up holds room of the area until it leaves");
    }

    /// The last reader of a copy given up ended, and its `blocks` were released.
    pub(super) fn left(&mut self, blocks: u64) {
        self.leaving = self
            .leaving
            .checked_sub(blocks)
            .assured("a copy was counted as leaving when it was given up");
    }
}

#[cfg(kani)]
#[path = "kani_proofs.rs"]
mod kani_proofs;
