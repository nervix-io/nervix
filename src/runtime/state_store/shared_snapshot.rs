//! The write of one checkpoint from a buffer its other readers go on sharing.
//!
//! Layer: infrastructure.
//! - **Owns.** Writing a shared payload without copying it whole, ending that write between two
//!   chunks when its caller leaves, and handing the chunks of a cut write to the maintenance.
//! - **Depends on.** The state store's namespace fence, installation barrier, chunk encoding and
//!   bounded executor.
//! - **Must not know.** What the payload holds, who else reads it, or when it is due.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use super::{
    generation::{CheckpointMetadata, RESTORE_STATE_CHUNK_BYTES, RESTORE_STATE_WORKING_BYTES},
    *,
};

impl RuntimeStateStore {
    /// Write `payload`, an immutable value its other readers go on sharing, as the checkpoint of
    /// `placement` at `revision`, and return whether it was written: a newer stored checkpoint
    /// stays, and so does everything a restore published for the domain after this call began.
    ///
    /// The payload is never copied whole. One that fits a chunk is stored inside its header, and a
    /// larger one is hashed and written from the shared buffer one chunk at a time, so the write
    /// takes a fixed allowance of bulk memory whatever the payload's size. `payload` lives until
    /// the write ended, also when the caller left before that, so whatever it keeps for the length
    /// of the write covers the write. A caller that leaves ends the write at the next chunk.
    pub(in crate::runtime) async fn persist_shared_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        payload: impl AsRef<[u8]> + Send + 'static,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        self.persist_shared_snapshot_while(placement, revision, payload, || true)
            .await
    }

    /// As [`Self::persist_shared_snapshot`], for a write that can come after the schedule ended the
    /// state it writes: nothing is written once `is_current` denies that anything restores the
    /// checkpoint again.
    ///
    /// The write asks under the installation barrier. The purge of the state a schedule ended takes
    /// that barrier after the schedule is installed, so no such checkpoint stays behind it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "borrows the bytes of the immutable payload the caller shares and reads \
                      whether its state is current; the write itself remains analyzed"
        )
    )]
    pub(in crate::runtime) async fn persist_shared_snapshot_while(
        &self,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        payload: impl AsRef<[u8]> + Send + 'static,
        is_current: impl Fn() -> bool + Send + 'static,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let placement = placement.clone();
        let length = payload.as_ref().len();
        let working_bytes = if length <= RESTORE_STATE_CHUNK_BYTES {
            let length = u64::try_from(length).verified("one chunk's length fits u64");
            Self::bounded_snapshot_working_bytes(length)?
        } else {
            RESTORE_STATE_WORKING_BYTES
        };
        let reservation = self
            .executor
            .reserve(nervix_execution::DataKind::Quiesce, working_bytes)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                let written = writer.write_shared_snapshot(
                    &placement,
                    revision,
                    payload.as_ref(),
                    &is_current,
                    &mut || {
                        cancellation
                            .check()
                            .change_context(RuntimePersistenceError::Cancelled)
                    },
                )?;
                if written {
                    writer.persist(PersistMode::Buffer)?;
                }
                Ok(written)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }
}

impl LatestSnapshotWriter {
    /// Write `payload` as the checkpoint of `placement` at `revision` unless the placement takes
    /// none or `is_current` denies it, with `check` before each chunk, and return whether it was
    /// written.
    ///
    /// Non-security BLAKE3: names and checks node-owned checkpoint chunks.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted storage caller supplies the cancellation check of one bounded \
                      chunk and one read of the schedule's published assignment; local callbacks \
                      remain analyzed"
        )
    )]
    fn write_shared_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        payload: &[u8],
        is_current: &impl Fn() -> bool,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        check()?;
        if payload.len() <= RESTORE_STATE_CHUNK_BYTES {
            let snapshot = PersistedRuntimeStateEntry {
                lineage: revision.lineage,
                lsm: revision.lsm,
                payload: payload.to_vec(),
            };
            return self.with_installation(|| {
                if !is_current() {
                    return Ok(false);
                }
                self.replace_owned_snapshot(placement, snapshot)
            });
        }
        let mut hasher = blake3::Hasher::new();
        for chunk in payload.chunks(RESTORE_STATE_CHUNK_BYTES) {
            check()?;
            hasher.update(chunk);
        }
        let metadata = CheckpointMetadata {
            lineage: revision.lineage,
            lsm: revision.lsm,
            length: u64::try_from(payload.len()).verified("a payload length fits u64"),
            digest: *hasher.finalize().as_bytes(),
        };
        self.with_installation(|| {
            if !is_current() {
                return Ok(false);
            }
            let Some(replaced) = self.replaceable(placement, revision)? else {
                return Ok(false);
            };
            let chunks = chunk_prefix(&replaced.key, &metadata);
            if let Err(cut) = copies::write_chunks(
                &self.failures,
                &self.checkpoint_chunks,
                &chunks,
                payload,
                check,
            ) {
                // No header selects what was written so far, unless the same checkpoint was stored
                // before: the maintenance tells the two apart.
                self.staging_signals.copy_released(chunks);
                return Err(cut);
            }
            self.select_header(
                &replaced.key,
                replaced.selected,
                revision,
                StoredCheckpoint::Segmented(metadata).encode()?,
                Some(metadata),
            )?;
            Ok(true)
        })
    }
}

#[cfg(test)]
#[path = "shared_snapshot_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
