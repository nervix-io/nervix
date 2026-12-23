//! Room in the node's staging area, in bytes: held for one file before the file exists, or promised
//! to an operation for all the files it will write.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** How many blocks a file takes, and the reservations and claims the node's staging
//!   users hold.
//! - **Depends on.** The staging room, which decides whom the area gives room next.
//! - **Must not know.** What the files hold, or what ends the wait of whoever asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{num::NonZeroU64, pin::Pin};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_staging_room::{HeldRoom, RoomClaim, RoomRefusal};

use super::{SnapshotStaging, SnapshotStagingError, StagedSnapshotWriter, writer::StagedFile};

/// How many bytes one block of the staging area stands for. A file holds whole blocks, so a small
/// one takes a whole block for its name, its metadata and its bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the staging area gives its room in one-MiB blocks, on every node alike, so a \
                  node can ask another for room in bytes"
    )
)]
const STAGING_BLOCK_BYTES: u64 = 1024 * 1024;

/// The room one or more files take together.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct StagingNeed {
    blocks: u64,
}

impl StagingNeed {
    /// What one file of `bytes` takes.
    pub(crate) fn of_file(bytes: u64) -> Self {
        Self {
            blocks: file_blocks(bytes).get(),
        }
    }

    /// What these files and `other` take together.
    pub(crate) fn and(self, other: Self) -> Self {
        Self {
            blocks: self
                .blocks
                .checked_add(other.blocks)
                .assured("one-MiB blocks of files a node can address number far below u64::MAX"),
        }
    }

    /// The room these files take, in MiB, which is what one block is.
    pub(crate) fn mebibytes(self) -> u64 {
        self.blocks
    }

    /// The room these files take, in bytes of whole blocks, as one node asks another for it. The
    /// last block of the largest area a `u64` counts ends one byte beyond it, and is named by that
    /// largest count, so [`Self::of_file`] of the answer is this need again.
    pub(crate) fn bytes(self) -> u64 {
        self.blocks.saturating_mul(STAGING_BLOCK_BYTES)
    }

    /// A claim is never empty: an operation without a file yet claims the block of its first one.
    fn blocks_to_claim(self) -> NonZeroU64 {
        NonZeroU64::new(self.blocks).unwrap_or(NonZeroU64::MIN)
    }
}

/// The blocks a file of `bytes` takes beyond what `room` holds, if any.
fn blocks_beyond(room: &HeldRoom, bytes: u64) -> Option<NonZeroU64> {
    let more = file_blocks(bytes).get().checked_sub(room.blocks())?;
    NonZeroU64::new(more)
}

/// The blocks a file of `bytes` takes.
pub(super) fn file_blocks(bytes: u64) -> NonZeroU64 {
    NonZeroU64::new(bytes.div_ceil(STAGING_BLOCK_BYTES)).unwrap_or(NonZeroU64::MIN)
}

/// Where the blocks of a file of `bytes` end.
pub(super) fn covered_bytes(bytes: u64) -> u64 {
    file_blocks(bytes)
        .get()
        .checked_mul(STAGING_BLOCK_BYTES)
        .assured("a file with room lies within the area, whose bytes a u64 counts")
}

/// The whole blocks of an area of `bytes`.
pub(super) fn area_blocks(bytes: u64) -> NonZeroU64 {
    file_blocks(bytes)
}

/// Room held for one file that does not exist yet. Dropping it gives the room back.
#[derive(Debug)]
pub(crate) struct StagingReservation {
    staging: SnapshotStaging,
    bytes: u64,
    room: HeldRoom,
}

impl StagingReservation {
    /// The most the file may hold.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Opens the file this room was held for. It needs no more room until it is dropped.
    pub(crate) async fn open(self) -> Result<StagedSnapshotWriter, Report<SnapshotStagingError>> {
        self.staging.open(self.bytes, self.room).await
    }

    /// Creates the empty file of a volume, which starts with this room.
    pub(super) async fn create(self) -> Result<StagedFile, Report<SnapshotStagingError>> {
        self.staging.create(self.room).await
    }
}

/// What an operation came to that takes the room of its file only where the area has it now.
#[derive(Debug)]
pub(crate) enum StagingAttempt<T> {
    Finished(T),
    /// The area has no room for the file. The operation let go of what it captured; its owner waits
    /// for the room of `needed` bytes and runs it again with what it was given.
    Short {
        needed: u64,
    },
}

/// The room one task waits for beside its other work. The wait holds nothing until the area gives
/// the room, and dropping it withdraws it.
#[derive(Default)]
pub(crate) struct AwaitedRoom {
    wait: Option<Pin<Box<dyn Future<Output = Option<StagingReservation>> + Send>>>,
}

impl AwaitedRoom {
    /// Waits for the room of one file of at most `bytes` from now on.
    pub(crate) fn wait_for(&mut self, staging: &SnapshotStaging, bytes: u64) {
        let staging = staging.clone();
        self.wait = Some(Box::pin(async move {
            match staging.reserve(bytes).await {
                Ok(room) => Some(room),
                // The area refuses only a file it could never hold. The attempt that runs next asks
                // for the same room, so it meets that refusal itself and reports it.
                Err(_) => None,
            }
        }));
    }

    /// Whether the task waits for room.
    pub(crate) fn is_pending(&self) -> bool {
        self.wait.is_some()
    }

    /// The room, once the area gave it, or nothing at once while the task waits for none. A caller
    /// that stops polling it keeps the place its wait has in the line.
    pub(crate) async fn given(&mut self) -> Option<StagingReservation> {
        let wait = self.wait.as_mut()?;
        let room = wait.await;
        self.wait = None;
        room
    }
}

/// The room one operation was promised for all of its files. Room it was promised and has not
/// taken yet is lent to files that end by themselves.
#[derive(Debug)]
pub(crate) struct StagingClaim {
    staging: SnapshotStaging,
    claim: RoomClaim,
}

impl StagingClaim {
    /// Waits until the files that borrowed this claim's room give `bytes` of it back, and holds
    /// them for one file. The caller holds no memory share those files may need to end.
    pub(crate) async fn hold(
        &self,
        bytes: u64,
    ) -> Result<StagingReservation, Report<SnapshotStagingError>> {
        let room = self
            .claim
            .hold(file_blocks(bytes))
            .await
            .map_err(self.staging.refused(bytes))?;
        Ok(self.staging.reservation(bytes, room))
    }

    /// Holds `bytes` of the claim's room for one file, unless other files are using them now.
    pub(crate) fn hold_now(
        &self,
        bytes: u64,
    ) -> Result<Option<StagingReservation>, Report<SnapshotStagingError>> {
        let held = self
            .claim
            .hold_now(file_blocks(bytes))
            .map_err(self.staging.refused(bytes))?;
        Ok(held.map(|room| self.staging.reservation(bytes, room)))
    }

    /// Holds the room of one more file of at most `bytes` beside the claim's other files if the area
    /// has it now: what the claim has left first, and the rest by a higher promise, which passes
    /// over nobody who waits.
    pub(crate) fn hold_more_now(
        &self,
        bytes: u64,
    ) -> Result<StagingReservation, Report<SnapshotStagingError>> {
        self.staging.blocks_within_area(bytes)?;
        match self.claim.hold_more_now(file_blocks(bytes)) {
            Some(room) => Ok(self.staging.reservation(bytes, room)),
            None => Err(Report::new(SnapshotStagingError::NoRoomNow)),
        }
    }

    /// Holds the room of one more file of at most `bytes`, as [`Self::hold_more_now`] does, but
    /// waits for the files that borrowed the claim's room once the area promised it. The caller
    /// holds no memory share and no stream those files may need to end.
    pub(crate) async fn hold_more(
        &self,
        bytes: u64,
    ) -> Result<StagingReservation, Report<SnapshotStagingError>> {
        self.staging.blocks_within_area(bytes)?;
        match self.claim.hold_more(file_blocks(bytes)).await {
            Some(room) => Ok(self.staging.reservation(bytes, room)),
            None => Err(Report::new(SnapshotStagingError::NoRoomNow)),
        }
    }

    /// Makes `room`, which a file of this claim holds, hold `bytes`, if the area can promise and
    /// give the difference now without passing over anyone who waits.
    pub(super) fn grow_now(
        &self,
        room: &HeldRoom,
        bytes: u64,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let Some(more) = blocks_beyond(room, bytes) else {
            return Ok(());
        };
        if self.claim.grow_now(room, more) {
            return Ok(());
        }
        Err(Report::new(SnapshotStagingError::NoRoomNow))
    }

    /// Makes `room`, which a file of this claim holds, hold `bytes`, as [`Self::hold_more`] holds
    /// the room of another file.
    pub(super) async fn grow(
        &self,
        room: &HeldRoom,
        bytes: u64,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let Some(more) = blocks_beyond(room, bytes) else {
            return Ok(());
        };
        if self.claim.grow(room, more).await {
            return Ok(());
        }
        Err(Report::new(SnapshotStagingError::NoRoomNow))
    }

    /// Waits until the files that borrowed this claim's room gave it back, and keeps it from then on
    /// for the operation's own files, which are given it at once. An operation calls its room in
    /// before it takes memory, so nothing it writes waits while it holds a share. The caller holds
    /// no memory share and no stream those files may need to end.
    pub(crate) async fn call_in(&self) {
        self.claim.call_in().await;
    }

    /// Lends the room the claim keeps for itself, and has not taken, to files that end by
    /// themselves again.
    pub(crate) fn lend(&self) {
        self.claim.lend();
    }

    /// Completes an open claim with the room of `more`, if the area can promise it now without
    /// passing over anyone who waits. Returns whether it did.
    pub(crate) fn complete_now(&self, more: StagingNeed) -> bool {
        self.claim.complete_now(more.blocks)
    }

    /// Waits until the area can promise the room of `more`, which an open claim's operation turned
    /// out to need, ahead of every new claim.
    pub(crate) async fn complete(
        &self,
        more: StagingNeed,
    ) -> Result<(), Report<SnapshotStagingError>> {
        self.claim
            .complete(more.blocks)
            .await
            .map_err(SnapshotStaging::refused_operation)
    }

    /// Says that an open claim's operation needs nothing more.
    pub(crate) fn completed(&self) {
        self.claim.completed();
    }

    /// Gives back what is promised above the room of `needed`, but never what the operation's files
    /// hold.
    pub(crate) fn shrink_to(&self, needed: StagingNeed) {
        self.claim.shrink_to(needed.blocks);
    }
}

impl SnapshotStaging {
    /// Says which file of `bytes` a refusal of the area is about.
    fn refused(
        &self,
        bytes: u64,
    ) -> impl FnOnce(Report<RoomRefusal>) -> Report<SnapshotStagingError> {
        let limit = self.limits.staging_bytes;
        move |refusal| {
            let context = match refusal.current_context() {
                RoomRefusal::LargerThanArea { .. } => SnapshotStagingError::QuotaExceeded {
                    actual: bytes,
                    limit,
                },
                RoomRefusal::BeyondClaim { left, .. } => SnapshotStagingError::BeyondClaim {
                    requested: bytes,
                    left: *left,
                },
            };
            refusal.change_context(context)
        }
    }

    /// Says how much the operation needed whose claim the area refused.
    fn refused_operation(refusal: Report<RoomRefusal>) -> Report<SnapshotStagingError> {
        let context = match refusal.current_context() {
            RoomRefusal::LargerThanArea { asked, area } => {
                SnapshotStagingError::OperationTooLarge {
                    needed: *asked,
                    area: *area,
                }
            }
            RoomRefusal::BeyondClaim { asked, left } => SnapshotStagingError::OperationTooLarge {
                needed: *asked,
                area: *left,
            },
        };
        refusal.change_context(context)
    }

    /// The blocks a file of `bytes` takes, or a refusal when it is larger than the whole area,
    /// which no wait could ever change.
    fn blocks_within_area(&self, bytes: u64) -> Result<NonZeroU64, Report<SnapshotStagingError>> {
        if bytes > self.limits.staging_bytes {
            return Err(Report::new(SnapshotStagingError::QuotaExceeded {
                actual: bytes,
                limit: self.limits.staging_bytes,
            }));
        }
        Ok(file_blocks(bytes))
    }

    pub(super) fn reservation(&self, bytes: u64, room: HeldRoom) -> StagingReservation {
        StagingReservation {
            staging: self.clone(),
            bytes,
            room,
        }
    }

    /// Waits for the room of one file of at most `bytes`. The caller holds no other staging room,
    /// no memory share and no stream to another node, which a file already written may need to end.
    ///
    /// Only a file larger than the whole area is refused. Dropping the wait withdraws it.
    pub(crate) async fn reserve(
        &self,
        bytes: u64,
    ) -> Result<StagingReservation, Report<SnapshotStagingError>> {
        let blocks = self.blocks_within_area(bytes)?;
        let room = self.room.file(blocks).await.map_err(self.refused(bytes))?;
        Ok(self.reservation(bytes, room))
    }

    /// Takes the room of one file of at most `bytes` if it is there now.
    pub(crate) fn reserve_now(
        &self,
        bytes: u64,
    ) -> Result<Option<StagingReservation>, Report<SnapshotStagingError>> {
        let blocks = self.blocks_within_area(bytes)?;
        let held = self.room.file_now(blocks).map_err(self.refused(bytes))?;
        Ok(held.map(|room| self.reservation(bytes, room)))
    }

    /// The room of a file its owner can do without: none while the area is full, and none for a file
    /// larger than the whole area.
    pub(crate) fn spare(&self, bytes: u64) -> Option<StagingReservation> {
        match self.reserve_now(bytes) {
            Ok(room) => room,
            // The only refusal: no area of this size ever holds the file.
            Err(_) => None,
        }
    }

    /// The room of one file of at most `bytes`: `held`, which an earlier wait was given, when it
    /// covers them, or else what the area has now.
    ///
    /// What the file holds can outgrow the room its owner waited for. The next wait then asks for at
    /// least twice as much as the last one, so an owner that waits while its state grows waits a few
    /// times rather than once for each step the state took.
    pub(crate) fn room_now(
        &self,
        held: Option<StagingReservation>,
        bytes: u64,
    ) -> Result<StagingAttempt<StagingReservation>, Report<SnapshotStagingError>> {
        let mut needed = bytes;
        if let Some(held) = held {
            if bytes <= held.bytes {
                return Ok(StagingAttempt::Finished(held));
            }
            if let Some(twice) = held.bytes.checked_mul(2) {
                needed = needed.max(twice.min(self.limits.staging_bytes));
            }
        }
        match self.reserve_now(bytes)? {
            Some(room) => Ok(StagingAttempt::Finished(room)),
            None => Ok(StagingAttempt::Short { needed }),
        }
    }

    /// Waits for a promise of all the room one operation needs. The caller holds no other staging
    /// room.
    ///
    /// Only an operation that needs more than the whole area is refused. Dropping the wait
    /// withdraws it.
    pub(crate) async fn claim(
        &self,
        needed: StagingNeed,
    ) -> Result<StagingClaim, Report<SnapshotStagingError>> {
        let claim = self
            .room
            .claim(needed.blocks_to_claim())
            .await
            .map_err(Self::refused_operation)?;
        Ok(self.claimed(claim))
    }

    /// Takes a promise of all the room one operation needs, if the area can make it now.
    pub(crate) fn claim_now(
        &self,
        needed: StagingNeed,
    ) -> Result<Option<StagingClaim>, Report<SnapshotStagingError>> {
        let claim = self
            .room
            .claim_now(needed.blocks_to_claim())
            .map_err(Self::refused_operation)?;
        Ok(claim.map(|claim| self.claimed(claim)))
    }

    /// Waits for a promise of the room an operation needs first, when it learns the rest from what
    /// it is about to write. See [`StagingClaim::complete`].
    ///
    /// Dropping the wait withdraws it.
    pub(crate) async fn open_claim(
        &self,
        needed: StagingNeed,
    ) -> Result<StagingClaim, Report<SnapshotStagingError>> {
        let claim = self
            .room
            .open_claim(needed.blocks_to_claim())
            .await
            .map_err(Self::refused_operation)?;
        Ok(self.claimed(claim))
    }

    fn claimed(&self, claim: RoomClaim) -> StagingClaim {
        StagingClaim {
            staging: self.clone(),
            claim,
        }
    }

    /// The bytes of the whole area.
    pub(crate) fn area_bytes(&self) -> u64 {
        self.limits.staging_bytes
    }
}
