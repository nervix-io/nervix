//! A staging area of a chosen size, how a test fills one, and an output that keeps what it takes in
//! order, as unit tests use them.
//!
//! Layer: test harness.
//! - **Owns.** A throwaway directory, its area and an executor, the promise that fills an area, and
//!   the bytes an ordered output took.
//! - **Depends on.** Snapshot staging and the executor.
//! - **Must not know.** What a test writes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "the staging area of the staging owner's unit tests")
)]

use std::time::Duration;

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{ChargedBytes, ExecutionConfig, Executor, MemoryClass, Reservation};
use nervix_primitives::sync::Arc;

use super::{
    LaidOutCheckpoint, MeasuredOutput, Measuring, OrderedOutput, SnapshotStaging,
    SnapshotStagingError, SnapshotStagingLimits, StagedDestination, StagedSnapshotWriter,
    StagingClaim, StagingNeed,
};

/// How long a test watches a wait that must not end.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "long enough for a broken wait to end, on any host")
)]
pub(super) const HELD_BACK: Duration = Duration::from_millis(100);

/// How long a test gives a wait that must end.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a bound that a broken wait passes and a loaded host keeps"
    )
)]
pub(super) const PROGRESS: Duration = Duration::from_secs(20);

impl SnapshotStaging {
    /// Promises the whole area to another operation, for as long as the answer is held. Nothing else
    /// may hold any of it yet.
    pub(crate) fn filled(&self) -> StagingClaim {
        self.claim_now(StagingNeed::of_file(self.area_bytes()))
            .assured("the whole area is a possible size")
            .assured("nothing holds any of the area")
    }

    /// Whether a further operation can be promised `mebibytes` of the area now.
    pub(crate) fn can_promise(&self, mebibytes: u64) -> bool {
        self.claim_now(StagingNeed::of_file(mebibytes * 1024 * 1024))
            .assured("a test asks for no more than the area")
            .is_some()
    }
}

pub(super) async fn charged(executor: &Executor, bytes: impl Into<Vec<u8>>) -> ChargedBytes {
    executor
        .charge_owned(MemoryClass::Bulk, bytes.into())
        .await
        .assured("a small test chunk is admitted")
}

/// Keeps the bytes it took.
#[derive(Default)]
pub(super) struct Taken(Vec<u8>);

impl OrderedOutput for Taken {
    type Finished = Vec<u8>;

    async fn take(&mut self, bytes: &[u8]) -> Result<(), Report<SnapshotStagingError>> {
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    async fn finish(self) -> Result<Vec<u8>, Report<SnapshotStagingError>> {
        Ok(self.0)
    }
}

/// State-read memory for `bytes` of late parts.
pub(super) async fn room_for_late_parts(executor: &Executor, bytes: u64) -> Reservation {
    executor
        .reserve(MemoryClass::StateRead, bytes)
        .await
        .assured("a test's class holds a few late parts")
}

/// The bytes of `layout` in the order a save without a file writes them: once for its late parts,
/// once for its length and digest, and once for its bytes. The layout states exactly what it writes
/// late, and its measurement names exactly its bytes.
pub(crate) async fn written_in_order<L: LaidOutCheckpoint>(
    layout: &L,
    executor: &Executor,
) -> Vec<u8> {
    let held = || executor.memory(MemoryClass::StateRead).reserved_bytes;
    let held_before = held();
    let room = room_for_late_parts(executor, layout.late_bytes()).await;
    let late = StagedSnapshotWriter::late_parts(executor, room);
    let late = run(layout, late, executor).await;
    let late_bytes = held()
        .checked_sub(held_before)
        .assured("nothing else gives memory back meanwhile");
    assert_eq!(
        late_bytes,
        layout.late_bytes(),
        "a layout states exactly what it writes late"
    );
    let late = Arc::new(late);
    let measured = StagedSnapshotWriter::in_order(Measuring::new(executor), late.clone());
    let measured = run(layout, measured, executor).await;
    let taken = StagedSnapshotWriter::in_order(Taken::default(), late);
    let taken = run(layout, taken, executor).await;
    assert_eq!(
        measured,
        MeasuredOutput {
            length: taken.len().arch_into(),
            digest: *blake3::hash(&taken).as_bytes(),
        },
        "the measurement names the bytes written in order"
    );
    taken
}

/// Writes `layout` into `output` once.
async fn run<L: LaidOutCheckpoint, D: StagedDestination>(
    layout: &L,
    mut output: StagedSnapshotWriter<D>,
    executor: &Executor,
) -> D::Finished {
    layout
        .write_into(&mut output, executor)
        .await
        .assured("the checkpoint is written");
    output
        .finish_written(executor)
        .await
        .assured("the output is complete")
}

pub(super) struct TestArea {
    directory: tempfile::TempDir,
    pub(super) executor: Executor,
    pub(super) staging: SnapshotStaging,
}

impl TestArea {
    pub(super) fn with_mebibytes(mebibytes: u64) -> Self {
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let executor = Executor::new(ExecutionConfig::default()).assured("default limits validate");
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            SnapshotStagingLimits {
                staging_bytes: mebibytes * 1024 * 1024,
            },
        );
        Self {
            directory,
            executor,
            staging,
        }
    }

    /// How many files the area holds.
    pub(super) fn files(&self) -> usize {
        std::fs::read_dir(self.directory.path())
            .assured("the staging directory exists")
            .count()
    }

    /// Whether a file of `mebibytes` has room now.
    pub(super) fn has_room_for(&self, mebibytes: u64) -> bool {
        self.staging
            .reserve_now(mebibytes * 1024 * 1024)
            .assured("the tests ask only for sizes the area could hold")
            .is_some()
    }
}
