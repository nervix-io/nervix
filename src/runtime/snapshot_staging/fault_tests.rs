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

use error_stack::ResultExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{DataKind, ExecutionConfig, Executor};
use nervix_primitives::sync::{Arc, StdArc, blocking::Mutex};

use super::{
    SnapshotStaging, SnapshotStagingError, SnapshotStagingLimits, StagedAssemblyBuilder,
    StagedSnapshotWriter,
};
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
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let (staging, _files, executor, recorded) = owned_staging(directory.path(), 1024 * 1024);
    let mut writer = staging.stage(5).await.assured("a healthy disk stages");
    // Linux's full device refuses a write as a full disk does.
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .assured("the Linux full device opens for writing");
    writer.go_on_in(full);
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

/// Each storage step of a volume and of an output over it is attempted through the node's files:
/// writing an admitted part, encoding one, synchronizing the volume, and reading it back.
#[nervix_primitives::test]
async fn a_fault_of_each_step_of_a_volume_reaches_the_owner() {
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let (staging, files, executor, recorded) = owned_staging(directory.path(), 8 * 1024 * 1024);
    let mut volume = staging.volume();
    let charged = |bytes: &'static [u8]| {
        let executor = executor.clone();
        async move {
            executor
                .charge_owned(DataKind::Source, bytes.to_vec())
                .await
                .assured("a small test chunk is admitted")
        }
    };

    files.fail_next(NodeFile::StagedArtifact, NodeFileOperation::Write);
    let refused = volume
        .append(charged(b"lost").await)
        .await
        .expect_err("the failing disk refuses the part");
    assert!(matches!(
        refused.current_context(),
        SnapshotStagingError::Write
    ));
    files.fail_next(NodeFile::StagedArtifact, NodeFileOperation::Write);
    let charge = executor
        .reserve(
            DataKind::Source,
            StagedSnapshotWriter::encoding_buffer_bytes(&executor),
        )
        .await
        .assured("an untouched class grants the encoding buffer");
    let refused = volume
        .encode(u64::MAX, charge, |output, _| {
            output
                .write_all(b"lost as well")
                .change_context(SnapshotStagingError::Encode)
        })
        .await
        .expect_err("the failing disk refuses the encoded part");
    assert!(!SnapshotStagingError::no_room_now_beneath(&refused));
    let part = volume
        .append(charged(b"kept").await)
        .await
        .assured("a healthy disk takes the part");
    let volume = Arc::new(
        volume
            .finish()
            .await
            .assured("a healthy disk completes the volume")
            .assured("a volume with parts has a file"),
    );

    let mut output = StagedAssemblyBuilder::around(staging.volume());
    output
        .place(volume.clone(), part)
        .assured("the output addresses the part");
    let output = output
        .finish(&executor)
        .await
        .assured("a healthy disk reads the part back");
    files.fail_next(NodeFile::StagedArtifact, NodeFileOperation::Read);
    let refused = output
        .reader()
        .next_chunk(64)
        .await
        .expect_err("the failing disk refuses the read");
    assert!(matches!(
        refused.current_context(),
        SnapshotStagingError::Read
    ));

    let mut unsynchronized = staging.volume();
    unsynchronized
        .append(charged(b"never synchronized").await)
        .await
        .assured("a healthy disk takes the part");
    files.fail_next(NodeFile::StagedArtifact, NodeFileOperation::Sync);
    let refused = unsynchronized
        .finish()
        .await
        .expect_err("the failing disk refuses to synchronize the volume");
    assert!(matches!(
        refused.current_context(),
        SnapshotStagingError::Write
    ));

    let operations: Vec<NodeFileOperation> = recorded
        .lock()
        .iter()
        .map(|fault| fault.operation)
        .collect();
    assert_eq!(
        operations,
        [
            NodeFileOperation::Write,
            NodeFileOperation::Write,
            NodeFileOperation::Read,
            NodeFileOperation::Sync,
        ]
    );
}

/// An area that has no room now is healthy storage.
#[nervix_primitives::test]
async fn a_volume_without_room_reaches_no_owner() {
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let (staging, _files, executor, recorded) = owned_staging(directory.path(), 1024 * 1024);
    let held = staging.stage(1).await.assured("an empty area has room");
    let refused = staging
        .volume()
        .append(
            executor
                .charge_owned(DataKind::Source, b"part".to_vec())
                .await
                .assured("a small test chunk is admitted"),
        )
        .await
        .expect_err("the area is full");
    assert!(SnapshotStagingError::no_room_now_beneath(&refused));
    assert!(recorded.lock().is_empty(), "{:?}", recorded.lock());
    drop(held);
}
