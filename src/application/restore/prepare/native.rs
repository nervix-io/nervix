//! Converting admitted archive metadata into native checkpoints.
//!
//! Layer: control plane.
//! - **Owns.** Passing immutable archived values, and the lifecycles a restore regrouped from them, to
//!   the current native streaming encoder.
//! - **Depends on.** The verified description's retained charge, native codecs, and the outputs a
//!   conversion writes into.
//! - **Must not know.** Publication authority, state-store keys, or remote transfer framing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_backup::DescribedRuntimeState;
use nervix_execution::{AdmissionError, Executor, MemoryClass, Reservation};
use nervix_models::{DomainName, ModelName};
use nervix_primitives::sync::Arc;

use super::{
    super::{
        conversions::{CheckpointConversion, CheckpointOutputs, Converted, ExpectedLength},
        partitions::{RegroupedLifecycle, RestoredPartitionError},
    },
    RestoreRefusal, VerifiedArchive,
};
use crate::runtime::{
    BackupBranchLifecycleEntry, RESTORE_STATE_WORKING_BYTES, SnapshotStagingError,
    StagedSnapshotWriter, write_restored_branch_lifecycle, write_restored_kafka_offsets,
};

/// About how many bytes a native checkpoint takes whose values the archive holds in
/// `archived_bytes`. Both name the same typed fields, one by one.
fn expected_length(archived_bytes: u64) -> ExpectedLength {
    let mut expected = ExpectedLength::default();
    expected.add(2, archived_bytes);
    expected
}

/// An archived branch lifecycle, or an archived set of Kafka offsets, as its native checkpoint.
///
/// The description and its reservation travel into each admitted job together. The encoder
/// materializes one native entry at a time; only serializer resolvers depend on entry count.
pub(in crate::application::restore) struct ArchivedRecordConversion<'a> {
    executor: &'a Executor,
    archive: &'a VerifiedArchive,
    domain_index: usize,
    index: usize,
    archived_bytes: u64,
}

impl CheckpointConversion for ArchivedRecordConversion<'_> {
    type Error = RestoreRefusal;

    fn late_bytes(&self) -> u64 {
        0
    }

    async fn convert<O: CheckpointOutputs>(
        &self,
        outputs: &O,
    ) -> Result<Option<Converted<O>>, Report<RestoreRefusal>> {
        let output = outputs
            .open(expected_length(self.archived_bytes))
            .await
            .change_context(RestoreRefusal::Unreadable)?;
        let charge = VerifiedArchive::reserve_native_checkpoint_encoding(self.executor)
            .await
            .change_context(RestoreRefusal::MetadataAdmission)?;
        let data = self.archive.data.clone();
        let domain_index = self.domain_index;
        let index = self.index;
        output
            .encode_artifact(charge, move |output, cancellation| {
                match &data.contents.description.domains[domain_index].state[index] {
                    DescribedRuntimeState::BranchLifecycle { lifecycle, .. } => {
                        write_restored_branch_lifecycle(
                            lifecycle
                                .branches
                                .iter()
                                .map(|entry| BackupBranchLifecycleEntry {
                                    key: entry
                                        .key
                                        .clone()
                                        .map_fields(nervix_backup::StateField::into_remote),
                                    last_ingestion: entry.last_ingestion,
                                    incarnation: entry.incarnation,
                                }),
                            &lifecycle.entity,
                            output,
                            cancellation,
                        )
                        .change_context(SnapshotStagingError::Encode)
                    }
                    DescribedRuntimeState::KafkaOffsets { offsets, .. } => {
                        write_restored_kafka_offsets(
                            offsets.applied_start_generation,
                            offsets.offsets.iter().map(|entry| {
                                (entry.topic.clone(), entry.partition, entry.next_offset)
                            }),
                            output,
                            cancellation,
                        )
                        .change_context(SnapshotStagingError::Encode)
                    }
                    DescribedRuntimeState::Inferencer { .. }
                    | DescribedRuntimeState::Wasm { .. }
                    | DescribedRuntimeState::Materialized { .. }
                    | DescribedRuntimeState::Deduplicator { .. }
                    | DescribedRuntimeState::Window { .. } => {
                        Err(Report::new(SnapshotStagingError::Encode))
                    }
                }
            })
            .await
            .map(Some)
            .change_context(RestoreRefusal::Unreadable)
    }
}

/// The branch lifecycle a restore regrouped for one unit of an entity, as its native checkpoint.
pub(in crate::application::restore) struct RegroupedLifecycleConversion<'a> {
    pub(in crate::application::restore) executor: &'a Executor,
    pub(in crate::application::restore) entity: &'a ModelName,
    pub(in crate::application::restore) lifecycle: Arc<RegroupedLifecycle>,
    /// How many bytes the archive holds the entity's lifecycles in, every unit's together.
    pub(in crate::application::restore) archived_bytes: u64,
}

impl CheckpointConversion for RegroupedLifecycleConversion<'_> {
    type Error = RestoredPartitionError;

    fn late_bytes(&self) -> u64 {
        0
    }

    async fn convert<O: CheckpointOutputs>(
        &self,
        outputs: &O,
    ) -> Result<Option<Converted<O>>, Report<RestoredPartitionError>> {
        let staging = || RestoredPartitionError::Staging {
            entity: self.entity.clone(),
        };
        let output = outputs
            .open(expected_length(self.archived_bytes))
            .await
            .change_context_lazy(staging)?;
        let charge = VerifiedArchive::reserve_native_checkpoint_encoding(self.executor)
            .await
            .change_context(RestoredPartitionError::Admission)?;
        let lifecycle = Arc::clone(&self.lifecycle);
        let entity = self.entity.clone();
        output
            .encode_artifact(charge, move |output, cancellation| {
                write_restored_branch_lifecycle(
                    lifecycle.entries.iter().cloned(),
                    &entity,
                    output,
                    cancellation,
                )
                .change_context(SnapshotStagingError::Encode)
            })
            .await
            .map(Some)
            .change_context_lazy(staging)
    }
}

impl VerifiedArchive {
    /// Native state and its serializer scratch have their own restore-metadata charges. Keep
    /// the restore bulk allowance as a floor and cover the output buffer at any configured size.
    pub(in crate::application::restore) async fn reserve_native_checkpoint_encoding(
        executor: &Executor,
    ) -> error_stack::Result<Reservation, AdmissionError> {
        executor
            .reserve(
                MemoryClass::Bulk,
                Self::native_checkpoint_encoding_bytes(executor),
            )
            .await
    }

    /// The bulk charge [`Self::reserve_native_checkpoint_encoding`] takes.
    pub(in crate::application::restore) fn native_checkpoint_encoding_bytes(
        executor: &Executor,
    ) -> u64 {
        let buffer = StagedSnapshotWriter::encoding_buffer_bytes(executor);
        RESTORE_STATE_WORKING_BYTES.max(buffer)
    }

    /// The archived state at `index` of `domain`, which is a branch lifecycle or a set of Kafka
    /// offsets, as its native checkpoint.
    pub(in crate::application::restore) fn record_conversion<'a>(
        &'a self,
        executor: &'a Executor,
        domain: &DomainName,
        index: usize,
    ) -> Result<ArchivedRecordConversion<'a>, Report<RestoreRefusal>> {
        let domain_index = self
            .data
            .contents
            .description
            .domains
            .iter()
            .position(|described| &described.capture.domain == domain)
            .ok_or_else(|| Report::new(RestoreRefusal::InvalidArchive))?;
        let archived = self.data.contents.description.domains[domain_index]
            .state
            .get(index)
            .ok_or_else(|| Report::new(RestoreRefusal::InvalidArchive))?;
        let record = match archived {
            DescribedRuntimeState::BranchLifecycle { record, .. }
            | DescribedRuntimeState::KafkaOffsets { record, .. } => record,
            DescribedRuntimeState::Inferencer { .. }
            | DescribedRuntimeState::Wasm { .. }
            | DescribedRuntimeState::Materialized { .. }
            | DescribedRuntimeState::Deduplicator { .. }
            | DescribedRuntimeState::Window { .. } => {
                return Err(Report::new(RestoreRefusal::InvalidArchive));
            }
        };
        Ok(ArchivedRecordConversion {
            executor,
            archive: self,
            domain_index,
            index,
            archived_bytes: record.length,
        })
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

    // Archived metadata, regrouped lifecycles and deduplicator keyspaces share this admission.
    #[rstest::rstest]
    #[case::large_chunk(ByteUnit::Mebibyte(4), 4 * 1024 * 1024)]
    #[case::within_the_floor(ByteUnit::Kibibyte(256), 2 * 1024 * 1024)]
    #[case::default_chunk(ByteUnit::Kibibyte(64), 2 * 1024 * 1024)]
    #[nervix_primitives::test]
    async fn native_checkpoint_restore_charges_staging_buffer(
        #[case] chunk: ByteUnit,
        #[case] expected: u64,
    ) {
        let executor = StagedSnapshotWriter::encoding_test_executor(chunk);
        let charge = VerifiedArchive::reserve_native_checkpoint_encoding(&executor)
            .await
            .assured("the test bulk budget fits the native restore encoder");
        StagedSnapshotWriter::assert_staging_encoding_charge(&executor, charge, expected).await;
    }
}
