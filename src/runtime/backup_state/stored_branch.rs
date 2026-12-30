//! One selected stored branch checkpoint copied into its own staging file and admitted before
//! archive conversion.
//!
//! Layer: data plane.
//! - **Owns.** A cut's unopened checkpoint selection, bounded cancellable staging and its revision.
//! - **Depends on.** The checkpoint reader, the staging room its caller holds, the executor and
//!   typed capture failures.
//! - **Must not know.** Archive paths, configuration Models or restore installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns selected stored branch capture")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one backup cut reads one selected immutable checkpoint"
    )
)]

use std::io::Read as _;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{AdmissionError, Executor, Reservation};

use super::{BackupStateCaptureError, ListedCheckpoint};
use crate::runtime::{
    RESTORE_STATE_CHUNK_BYTES, SnapshotStagingError, StagedSnapshotWriter, StagingReservation,
    snapshot_staging::MappedArtifact, window_archive::CapturedWindowState,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "branch backup holds bounded hashing and filesystem metadata beside its buffers"
    )
)]
const STAGING_FRAMING_BYTES: u64 = 8 * 1024;

pub(crate) struct StoredBranchCheckpoint {
    checkpoint: ListedCheckpoint,
    stored_bytes: u64,
}

pub(in crate::runtime) struct OpenedBranchCheckpoint {
    pub(in crate::runtime) revision: u64,
    pub(in crate::runtime) view: MappedArtifact,
}

impl StoredBranchCheckpoint {
    /// A retained segment, its Fjall read, the transfer block and the staged output buffer
    /// overlap. Inline value copies have their own metadata charge.
    async fn reserve_staging(
        executor: &Executor,
    ) -> error_stack::Result<Reservation, AdmissionError> {
        let segment_bytes: u64 = RESTORE_STATE_CHUNK_BYTES.arch_into();
        let read_bytes = segment_bytes
            .checked_mul(3)
            .verified("three persisted segments fit in u64");
        let working = read_bytes
            .checked_add(STAGING_FRAMING_BYTES)
            .verified("the persisted segments and framing fit in u64");
        let output_bytes = StagedSnapshotWriter::encoding_buffer_bytes(executor).max(segment_bytes);
        let working = working
            .checked_add(output_bytes)
            .verified("the resolved output buffer fits in the validated u32 chunk bound");
        executor
            .reserve(nervix_execution::DataKind::Quiesce, working)
            .await
    }

    pub(in crate::runtime) fn new(
        checkpoint: ListedCheckpoint,
    ) -> error_stack::Result<Self, BackupStateCaptureError> {
        let stored_bytes = checkpoint.stored_bytes().change_context_lazy(|| {
            BackupStateCaptureError::StateSize {
                entity: checkpoint.placement.identifier.clone(),
            }
        })?;
        Ok(Self {
            checkpoint,
            stored_bytes,
        })
    }

    /// The length of the file the checkpoint is copied into before it is read. The caller holds
    /// room for that much before it opens the checkpoint.
    pub(crate) fn stored_bytes(&self) -> u64 {
        self.stored_bytes
    }

    /// The stored keyspace, read and charged through `executor`, which may draw from the
    /// capture's allowances. Its file takes `room`.
    pub(crate) async fn open_keyspace(
        self,
        room: StagingReservation,
        executor: &Executor,
        schema: &arrow_schema::Schema,
    ) -> error_stack::Result<crate::runtime::CapturedDeduplicatorKeyspace, BackupStateCaptureError>
    {
        let entity = self.checkpoint.placement.identifier.clone();
        let opened = self.open(room, executor).await?;
        crate::runtime::CapturedDeduplicatorKeyspace::stored(
            executor,
            opened.revision,
            opened.view,
            schema,
        )
        .await
        .change_context(BackupStateCaptureError::Keyspace { entity })
    }

    /// The stored window, read and charged through `executor`, which may draw from the capture's
    /// allowances. Its file takes `room`.
    pub(crate) async fn open_window(
        self,
        room: StagingReservation,
        executor: &Executor,
        input: &nervix_primitives::sync::StdArc<arrow_schema::Schema>,
        arguments: &nervix_primitives::sync::StdArc<arrow_schema::Schema>,
    ) -> error_stack::Result<Option<CapturedWindowState>, BackupStateCaptureError> {
        let entity = self.checkpoint.placement.identifier.clone();
        let opened = self.open(room, executor).await?;
        CapturedWindowState::stored(executor, opened.revision, opened.view, input, arguments)
            .await
            .change_context(BackupStateCaptureError::Window { entity })
    }

    /// The caller has selected the current scheduled owner and schema before calling this.
    /// Only this checkpoint is read. Its view, rather than decoded rows or keys, survives staging.
    /// Every charge is taken through `executor`, which may draw from the capture's allowances. The
    /// view keeps its file, and `room` with it, until it is dropped.
    pub(in crate::runtime) async fn open(
        self,
        room: StagingReservation,
        executor: &Executor,
    ) -> error_stack::Result<OpenedBranchCheckpoint, BackupStateCaptureError> {
        let entity = self.checkpoint.placement.identifier.clone();
        let length = self.stored_bytes;
        let conversion_bytes = length.checked_mul(3).ok_or_else(|| {
            Report::new(BackupStateCaptureError::Admission {
                entity: entity.clone(),
            })
        })?;
        // ListedCheckpoint also permits inline values. Admission precedes opening either form,
        // covering the Fjall value, aligned stored header and decoded inline payload together.
        let conversion = executor
            .reserve(nervix_execution::DataKind::Quiesce, conversion_bytes.max(1))
            .await
            .change_context_lazy(|| BackupStateCaptureError::Admission {
                entity: entity.clone(),
            })?;
        let working = Self::reserve_staging(executor)
            .await
            .change_context_lazy(|| BackupStateCaptureError::Admission {
                entity: entity.clone(),
            })?;
        let writer = room
            .open()
            .await
            .change_context(BackupStateCaptureError::Storage)?;
        let (artifact, revision) = writer
            .encode_artifact_with_result(working, move |output, cancellation| {
                let _conversion = conversion;
                cancellation
                    .check()
                    .change_context(SnapshotStagingError::Cancelled)?;
                let (revision, mut reader) = self
                    .checkpoint
                    .open_with_revision()
                    .change_context(SnapshotStagingError::Read)?;
                let mut block = [0_u8; RESTORE_STATE_CHUNK_BYTES];
                loop {
                    cancellation
                        .check()
                        .change_context(SnapshotStagingError::Cancelled)?;
                    let count = reader
                        .read(&mut block)
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Read)?;
                    if count == 0 {
                        break;
                    }
                    output
                        .write_all(&block[..count])
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Write)?;
                }
                Ok(revision)
            })
            .await
            .change_context(BackupStateCaptureError::Storage)?;
        let view = artifact.into_mapped_with(executor).await.map_err(|error| {
            match error.current_context() {
                SnapshotStagingError::Admission => {
                    error.change_context(BackupStateCaptureError::Admission { entity })
                }
                _ => error.change_context(BackupStateCaptureError::Storage),
            }
        })?;
        Ok(OpenedBranchCheckpoint { revision, view })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use ubyte::ByteUnit;

    use super::*;

    #[rstest::rstest]
    #[case::large_chunk(ByteUnit::Mebibyte(4), 4 * 1024 * 1024 + 200 * 1024)]
    #[case::small_chunk(ByteUnit::Kibibyte(32), 264 * 1024)]
    #[nervix_primitives::test]
    async fn stored_branch_capture_charges_staging_buffer(
        #[case] chunk: ByteUnit,
        #[case] expected: u64,
    ) {
        let executor = StagedSnapshotWriter::encoding_test_executor(chunk);
        let charge = StoredBranchCheckpoint::reserve_staging(&executor)
            .await
            .assured("the test bulk budget fits the stored branch encoder");
        StagedSnapshotWriter::assert_staging_encoding_charge(&executor, charge, expected).await;
    }
}
