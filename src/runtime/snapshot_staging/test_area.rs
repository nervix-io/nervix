//! A staging area of a chosen size, as the staging owner's unit tests use one.
//!
//! Layer: test harness.
//! - **Owns.** A throwaway directory, its area and an executor.
//! - **Depends on.** Snapshot staging and the executor.
//! - **Must not know.** What a test writes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "the staging area of the staging owner's unit tests")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_execution::{ChargedBytes, ExecutionConfig, Executor, MemoryClass};

use super::{SnapshotStaging, SnapshotStagingLimits};

/// How long a test watches a wait that must not end.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "long enough for a broken wait to end, on any host")
)]
pub(super) const HELD_BACK: Duration = Duration::from_millis(100);

/// How long a test gives a wait that must end.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "a bound that a broken wait passes and a loaded host keeps")
)]
pub(super) const PROGRESS: Duration = Duration::from_secs(20);

pub(super) async fn charged(executor: &Executor, bytes: impl Into<Vec<u8>>) -> ChargedBytes {
    executor
        .charge_owned(MemoryClass::Bulk, bytes.into())
        .await
        .assured("a small test chunk is admitted")
}

pub(super) struct TestArea {
    directory: tempfile::TempDir,
    pub(super) executor: Executor,
    pub(super) staging: SnapshotStaging,
}

impl TestArea {
    pub(super) fn with_mebibytes(mebibytes: u64) -> Self {
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let executor =
            Executor::new(ExecutionConfig::default()).assured("default limits validate");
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
