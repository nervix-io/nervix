//! Owner tests for storage faults in the node's snapshot staging files.
//!
//! Layer: test harness.
//! - **Owns.** The evidence that a fault of the staging disk reaches the node's owner with the
//!   operation that failed, while a staging quota on healthy storage reaches no owner.
//! - **Depends on.** Snapshot staging, the node file boundary and its injected faults.
//! - **Must not know.** How the node's owner ends the node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "snapshot staging storage fault regressions")
)]

use meticulous::ResultExt as _;
use nervix_execution::{ExecutionConfig, Executor};
use nervix_primitives::sync::{StdArc, blocking::Mutex};

use super::{SnapshotStaging, SnapshotStagingError, SnapshotStagingLimits};
use crate::node_files::{NodeFile, NodeFileFault, NodeFileOperation, NodeFiles};

type Recorded = StdArc<Mutex<Vec<NodeFileFault>>>;

fn owned_staging(
    directory: &std::path::Path,
    staging_bytes: u64,
) -> (SnapshotStaging, NodeFiles, Executor, Recorded) {
    let recorded: Recorded = StdArc::new(Mutex::new(Vec::new()));
    let sink = recorded.clone();
    let files = NodeFiles::owned_by(move |fault| sink.lock().push(fault));
    let executor = Executor::new(ExecutionConfig::default()).assured("default limits validate");
    let staging = SnapshotStaging::new_for_node(
        directory.to_path_buf(),
        executor.clone(),
        SnapshotStagingLimits { staging_bytes },
        files.clone(),
    );
    (staging, files, executor, recorded)
}

#[nervix_primitives::test]
async fn a_failed_staged_write_reaches_the_owner_and_keeps_its_typed_report() {
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let (staging, files, executor, recorded) = owned_staging(directory.path(), 1024 * 1024);
    let mut writer = staging.stage(5).await.assured("a healthy disk stages");
    files.fail_next(NodeFile::StagedArtifact, NodeFileOperation::Write);
    let chunk = executor
        .charge_owned(nervix_execution::DataKind::Source, b"bytes".to_vec())
        .await
        .assured("a small test chunk is admitted");
    let error = writer
        .write_chunk(chunk)
        .await
        .expect_err("the failing disk refuses the write");
    assert!(matches!(
        error.current_context(),
        SnapshotStagingError::Write
    ));
    let faults = recorded.lock().clone();
    assert_eq!(faults.len(), 1, "{faults:?}");
    assert_eq!(faults[0].file, NodeFile::StagedArtifact);
    assert_eq!(faults[0].operation, NodeFileOperation::Write);
}

#[cfg(target_os = "linux")]
#[nervix_primitives::test]
async fn a_full_device_write_reports_the_kernel_error_to_the_owner() {
    use meticulous::OptionExt as _;

    let directory = tempfile::tempdir().assured("the staging directory opens");
    let (staging, _files, executor, recorded) = owned_staging(directory.path(), 1024 * 1024);
    let mut writer = staging.stage(5).await.assured("a healthy disk stages");
    let (_, path) = writer
        .file
        .take()
        .assured("the admitted writer owns its temporary path")
        .into_parts();
    // Keep the staging file's cleanup while exercising Linux's real ENOSPC write.
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .assured("the Linux full device opens for writing");
    writer.file = Some(tempfile::NamedTempFile::from_parts(full, path));
    let chunk = executor
        .charge_owned(nervix_execution::DataKind::Source, b"bytes".to_vec())
        .await
        .assured("a small test chunk is admitted");

    let error = writer
        .write_chunk(chunk)
        .await
        .expect_err("the kernel refuses the staged write");

    assert!(matches!(
        error.current_context(),
        SnapshotStagingError::Write
    ));
    let faults = recorded.lock();
    assert_eq!(faults.len(), 1, "{faults:?}");
    assert_eq!(faults[0].file, NodeFile::StagedArtifact);
    assert_eq!(faults[0].operation, NodeFileOperation::Write);
    assert_eq!(faults[0].code(), libc::ENOSPC);
}

#[nervix_primitives::test]
async fn a_failed_read_of_a_staged_artifact_reaches_the_owner() {
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let (staging, files, executor, recorded) = owned_staging(directory.path(), 1024 * 1024);
    let mut writer = staging.stage(5).await.assured("a healthy disk stages");
    let chunk = executor
        .charge_owned(nervix_execution::DataKind::Source, b"bytes".to_vec())
        .await
        .assured("a small test chunk is admitted");
    writer
        .write_chunk(chunk)
        .await
        .assured("a healthy disk takes the write");
    let artifact = writer
        .finish_artifact()
        .await
        .assured("a healthy disk seals the artifact");
    files.fail_next(NodeFile::StagedArtifact, NodeFileOperation::Read);
    let mut reader = artifact.open_at(0).assured("the artifact opens");
    let mut buffer = [0_u8; 5];
    std::io::Read::read(&mut reader, &mut buffer).expect_err("the failing disk refuses the read");
    let faults = recorded.lock().clone();
    assert_eq!(faults.len(), 1, "{faults:?}");
    assert_eq!(faults[0].operation, NodeFileOperation::Read);
}

#[nervix_primitives::test]
async fn a_staging_quota_on_healthy_storage_reaches_no_owner() {
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let (staging, _files, executor, recorded) = owned_staging(directory.path(), 1024 * 1024);
    let Err(refused) = staging.stage(2 * 1024 * 1024).await else {
        panic!("a snapshot larger than the whole quota is refused");
    };
    assert!(matches!(
        refused.current_context(),
        SnapshotStagingError::QuotaExceeded { .. }
    ));
    let mut writer = staging.stage(3).await.assured("a healthy disk stages");
    let chunk = executor
        .charge_owned(nervix_execution::DataKind::Source, b"too long".to_vec())
        .await
        .assured("a small test chunk is admitted");
    let longer = writer
        .write_chunk(chunk)
        .await
        .expect_err("bytes past the declared length are refused");
    assert!(matches!(
        longer.current_context(),
        SnapshotStagingError::LengthMismatch { .. }
    ));
    assert!(recorded.lock().is_empty(), "{:?}", recorded.lock());
}
