//! Checkpoints this node saves itself: through one staged file while the staging area has room for
//! it, and otherwise straight into the chunks they are stored in.
//!
//! Layer: infrastructure.
//! - **Owns.** Which of the two ways a save takes, the runs a checkpoint is written in so that its
//!   bytes reach their chunks in order, and the memory those runs share.
//! - **Depends on.** The writer of sealed checkpoints, the receiver of a copy's chunks, the staging
//!   area and the executor that admits the memory.
//! - **Must not know.** What a checkpoint holds, when its owner saves it, or who reads it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use arch_into::ArchInto as _;
use nervix_execution::{COOPERATIVE_UNIT_BYTES, Cancellation, DataKind};
use nervix_models::CheckpointRevision;

use super::{
    copies::{CopyReceiver, CopySelection},
    generation::{CheckpointMetadata, StateNamespace},
    *,
};
use crate::runtime::{
    SnapshotStaging, SnapshotStagingError, StagedDestination, StagedSnapshotWriter,
    snapshot_staging::{LaidOutCheckpoint, LateParts, Measuring, OrderedOutput},
};

impl RuntimeStateStore {
    /// Saves the checkpoint `layout` lays out as the one `placement` holds at `revision`, and
    /// returns once it is on stable storage. The save is inert once the placement holds that
    /// revision or a newer one, or a restore replaced its state.
    ///
    /// A save never waits for staging room, because a stop, a planned move and every other change
    /// of its node wait for the save. While the area has room, the checkpoint is encoded once, into
    /// a file. Without room it is saved as [`Self::save_in_chunks`] saves it.
    pub(in crate::runtime) async fn save_laid_out<L: LaidOutCheckpoint>(
        store: &Arc<Self>,
        staging: &SnapshotStaging,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        layout: &L,
        executor: &Executor,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let when = CopySelection::Newer;
        let Some(room) = staging.spare(layout.bound()) else {
            return Self::save_in_chunks(store, placement, revision, layout, when, executor).await;
        };
        let mut file = room
            .open()
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        layout
            .write_into(&mut file, executor)
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        let artifact = file
            .finish_written(executor)
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        store
            .publish_checkpoint_artifact(placement, revision, Arc::new(artifact), when)
            .await
    }

    /// Measures a repeatable native encoder and then writes it directly into the store's chunks.
    /// The caller's allowance covers the encoder, one stored chunk and the stable input it uses
    /// across both passes. A save stamped by this capture can replace the same revision.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one bounded, repeatable native encoder")
    )]
    pub(in crate::runtime) async fn save_encoded_in_chunks(
        store: &Arc<Self>,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        executor: &Executor,
        encoding_bytes: u64,
        bound: u64,
        encode: impl Fn(
            &mut dyn std::io::Write,
            &Cancellation,
        ) -> Result<(), Report<SnapshotStagingError>>
        + Clone
        + Send
        + 'static,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let namespace = store.selected_namespace(&placement.domain).await?;
        let mut measuring = StagedSnapshotWriter::in_order(
            Measuring::new(executor),
            Arc::new(LateParts::default()),
        );
        let charge = executor
            .reserve(DataKind::Quiesce, encoding_bytes)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        measuring
            .encode(bound, charge, encode.clone())
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        let measured = measuring
            .finish_written(executor)
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        let metadata = CheckpointMetadata {
            lineage: revision.lineage,
            lsm: revision.lsm,
            length: measured.length,
            digest: measured.digest,
        };
        let charge = executor
            .reserve(DataKind::Quiesce, CopyReceiver::chunk_charge(&metadata))
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let when = CopySelection::NotOlder;
        let Some(receiver) =
            Self::receive_save(store, namespace, placement, metadata, when, charge).await?
        else {
            return Ok(());
        };
        let scratch = executor
            .reserve(DataKind::Quiesce, encoding_bytes)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let receiver = receiver.write_encoded(scratch, encode).await?;
        let complete = receiver
            .finish()
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        complete.install(when).await.map(|_| ())
    }

    /// Saves the checkpoint `layout` lays out as the one `placement` holds at `revision`, encoded
    /// straight into the chunks it is stored in, and returns once it is on stable storage. The
    /// placement keeps what it selects where `when` says so, and the save is inert once a restore
    /// replaced the placement's state.
    ///
    /// No file is needed, at the cost of encoding the checkpoint again: once for the length and
    /// digest its chunks are filed under, once into those chunks, and before both for the parts it
    /// writes late, where it has any.
    ///
    /// The encoder's peak, late parts and the receiver's one chunk are admitted together as
    /// Quiesce work, before the save takes storage or waits for any of them.
    pub(in crate::runtime) async fn save_in_chunks<L: LaidOutCheckpoint>(
        store: &Arc<Self>,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        layout: &L,
        when: CopySelection,
        executor: &Executor,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        // A restore that replaces the namespace while the save is encoded makes the save inert.
        let namespace = store.selected_namespace(&placement.domain).await?;
        let save = LaidOutSave {
            store,
            namespace,
            placement,
            revision,
            layout,
            when,
        };
        let chunk: u64 = RESTORE_STATE_CHUNK_BYTES.arch_into();
        let admission_error = || Report::new(RuntimePersistenceError::StorageAdmission);
        let working = layout.working_bytes(executor).ok_or_else(admission_error)?;
        let with_late_parts = working
            .checked_add(layout.late_bytes())
            .ok_or_else(admission_error)?;
        let share = with_late_parts
            .checked_add(chunk)
            .ok_or_else(admission_error)?;
        let save = &save;
        executor
            .within_allowance(DataKind::Quiesce, share, |share| async move {
                save.write(&share).await
            })
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?
    }
}

/// The save of a laid-out checkpoint that goes straight into its chunks.
struct LaidOutSave<'s, L> {
    store: &'s Arc<RuntimeStateStore>,
    /// The namespace the placement's domain selected when the save began.
    namespace: StateNamespace,
    placement: &'s RuntimeStatePlacement,
    revision: CheckpointRevision,
    layout: &'s L,
    when: CopySelection,
}

impl<L: LaidOutCheckpoint> LaidOutSave<'_, L> {
    /// Writes the checkpoint, charging what its runs hold beside its encoded parts to `share`.
    async fn write(&self, share: &Executor) -> error_stack::Result<(), RuntimePersistenceError> {
        let mut late = LateParts::default();
        let late_bytes = self.layout.late_bytes();
        if late_bytes > 0 {
            let room = share
                .reserve(DataKind::Quiesce, late_bytes)
                .await
                .change_context(RuntimePersistenceError::StorageAdmission)?;
            late = self
                .run(StagedSnapshotWriter::late_parts(share, room), share)
                .await?;
        }
        let late = Arc::new(late);
        let measured = StagedSnapshotWriter::in_order(Measuring::new(share), late.clone());
        let measured = self.run(measured, share).await?;
        let metadata = CheckpointMetadata {
            lineage: self.revision.lineage,
            lsm: self.revision.lsm,
            length: measured.length,
            digest: measured.digest,
        };
        let charge = share
            .reserve(DataKind::Quiesce, CopyReceiver::chunk_charge(&metadata))
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let receiver = RuntimeStateStore::receive_save(
            self.store,
            self.namespace,
            self.placement,
            metadata,
            self.when,
            charge,
        )
        .await?;
        let Some(receiver) = receiver else {
            return Ok(());
        };
        let chunks = SavedChunks {
            receiver,
            when: self.when,
        };
        self.run(StagedSnapshotWriter::in_order(chunks, late), share)
            .await
    }

    /// Writes the checkpoint into `output` once.
    async fn run<D: StagedDestination>(
        &self,
        mut output: StagedSnapshotWriter<D>,
        share: &Executor,
    ) -> error_stack::Result<D::Finished, RuntimePersistenceError> {
        self.layout
            .write_into(&mut output, share)
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        output
            .finish_written(share)
            .await
            .change_context(RuntimePersistenceError::EncodeState)
    }
}

/// The chunks a save is encoded into. It holds one of them at a time, and once it is complete its
/// placement selects them unless it keeps what it selects by then.
struct SavedChunks {
    receiver: CopyReceiver,
    when: CopySelection,
}

impl OrderedOutput for SavedChunks {
    type Finished = ();

    async fn take(&mut self, bytes: &[u8]) -> error_stack::Result<(), SnapshotStagingError> {
        for unit in bytes.chunks(COOPERATIVE_UNIT_BYTES.arch_into()) {
            nervix_primitives::task::consume_budget().await;
            self.receiver
                .write(unit)
                .await
                .change_context(SnapshotStagingError::Write)?;
            nervix_execution::yield_unit().await;
        }
        Ok(())
    }

    /// Returns once the save is on stable storage.
    async fn finish(self) -> error_stack::Result<(), SnapshotStagingError> {
        let written = self
            .receiver
            .finish()
            .await
            .change_context(SnapshotStagingError::Write)?;
        written
            .install(self.when)
            .await
            .change_context(SnapshotStagingError::Write)?;
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "saves_tests.rs"]
mod tests;
