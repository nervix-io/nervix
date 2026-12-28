//! Bounded publication of one native checkpoint within its selected domain namespace.
//!
//! Layer: infrastructure.
//! - **Owns.** Streaming immutable checkpoint chunks, verifying their digest and durably replacing
//!   the checkpoint header after its data is durable.
//! - **Depends on.** The state store's namespace fence, installation barrier and chunk encoding.
//! - **Must not know.** Archive layouts, graph plans or restore consensus authority.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use std::io::Read;

use nervix_models::LocalDatabaseOperation;

use super::{generation::*, *};

/// A periodic writer pins its namespace before it waits for the executor's workers.
pub(in crate::runtime) struct CheckpointStreamWriter {
    writer: LatestSnapshotWriter,
    chunks: Keyspace,
}

impl RuntimeStateStore {
    pub(in crate::runtime) fn checkpoint_stream_writer(&self) -> CheckpointStreamWriter {
        CheckpointStreamWriter {
            writer: self.latest_snapshot_writer(),
            chunks: self.checkpoint_chunks.clone(),
        }
    }

    /// Publish the sealed checkpoint `artifact` holds as the checkpoint of `placement` at
    /// `revision`, in bounded segments whose data is durable before the header that selects them.
    ///
    /// The namespace is pinned before the write waits for admission. The write runs on the storage
    /// workers under the fixed restore working reservation and retains the artifact until it ends,
    /// including when it is cancelled.
    pub(in crate::runtime) async fn publish_checkpoint_artifact(
        &self,
        placement: &RuntimeStatePlacement,
        revision: nervix_models::CheckpointRevision,
        artifact: Arc<crate::runtime::StagedArtifact>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.write_checkpoint_artifact(placement, revision, artifact, PersistMode::SyncAll)
            .await
    }

    /// Persist a frozen owner's sealed checkpoint with the handoff's buffered write contract.
    pub(in crate::runtime) async fn persist_handoff_artifact(
        &self,
        placement: &RuntimeStatePlacement,
        revision: nervix_models::CheckpointRevision,
        artifact: Arc<crate::runtime::StagedArtifact>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.write_checkpoint_artifact(placement, revision, artifact, PersistMode::Buffer)
            .await
    }

    async fn write_checkpoint_artifact(
        &self,
        placement: &RuntimeStatePlacement,
        revision: nervix_models::CheckpointRevision,
        artifact: Arc<crate::runtime::StagedArtifact>,
        mode: PersistMode,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = self.checkpoint_stream_writer();
        let placement = placement.clone();
        let reservation = self
            .executor
            .reserve(
                nervix_execution::DataKind::Quiesce,
                crate::runtime::RESTORE_STATE_WORKING_BYTES,
            )
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        // Publishing a staged checkpoint answers no waiting caller, so a full queue holds it back
        // rather than losing the checkpoint.
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                let file = artifact
                    .open_at(0)
                    .change_context(RuntimePersistenceError::RestoreRead)?;
                writer.write_checkpoint_stream(
                    &placement,
                    CheckpointMetadata {
                        lineage: revision.lineage,
                        lsm: revision.lsm,
                        length: artifact.length(),
                        digest: artifact.digest(),
                    },
                    file,
                    mode,
                    || {
                        cancellation
                            .check()
                            .change_context(RuntimePersistenceError::Cancelled)
                    },
                )
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }
}

impl CheckpointStreamWriter {
    /// The selected namespace is retained before waiting for the writer barrier. A publication
    /// replacing it makes this write inert. Every storage batch holds at most one 64 KiB chunk;
    /// readers retain the database view that selected their header through all chunk reads.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted storage owner supplies an immutable file reader and checks \
                      cancellation between bounded chunks"
        )
    )]
    #[cfg(test)]
    pub(in crate::runtime) fn publish_checkpoint_stream(
        &self,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        reader: impl Read,
        check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.write_checkpoint_stream(placement, metadata, reader, PersistMode::SyncAll, check)
    }

    /// Non-security BLAKE3: detects changed or incomplete bytes in the selected local checkpoint.
    fn write_checkpoint_stream(
        &self,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        mut reader: impl Read,
        mode: PersistMode,
        mut check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = &self.writer;
        writer.with_installation(|| {
            check()?;
            let namespace = writer.active_namespace(&writer.namespace_view, &placement.domain)?;
            if namespace != writer.active_namespace(&writer.db.snapshot(), &placement.domain)? {
                return Ok(());
            }
            let placement_key = namespace.key(placement)?;
            let current = writer.selected(&writer.db.snapshot(), &placement_key)?;
            if current
                .revision
                .is_some_and(|revision| revision >= metadata.revision())
            {
                return Ok(());
            }
            let chunk_bytes = u64::try_from(RESTORE_STATE_CHUNK_BYTES)
                .verified("a bounded checkpoint chunk fits u64");
            if matches!(mode, PersistMode::Buffer) && metadata.length <= chunk_bytes {
                let length = usize::try_from(metadata.length)
                    .verified("a length bounded by the chunk fits usize");
                let mut payload = vec![0; length];
                reader
                    .read_exact(&mut payload)
                    .change_context(RuntimePersistenceError::RestoreRead)?;
                check_checkpoint_end(&mut reader, blake3::hash(&payload), metadata)?;
                writer.select_payload(
                    &placement_key,
                    current,
                    PersistedRuntimeStateEntry {
                        lineage: metadata.lineage,
                        lsm: metadata.lsm,
                        payload,
                    },
                )?;
                return writer.persist(mode);
            }
            let prefix = chunk_prefix(&placement_key, &metadata);
            let mut buffer = vec![0; RESTORE_STATE_CHUNK_BYTES];
            let mut offset = 0_u64;
            let mut hasher = blake3::Hasher::new();
            while offset < metadata.length {
                check()?;
                let size = usize::try_from(
                    (metadata.length - offset)
                        .min(u64::try_from(buffer.len()).verified("bounded buffer fits")),
                )
                .verified("a bounded chunk fits the address space");
                reader
                    .read_exact(&mut buffer[..size])
                    .change_context(RuntimePersistenceError::RestoreRead)?;
                hasher.update(&buffer[..size]);
                let mut key = prefix.clone();
                key.extend_from_slice(&offset.to_be_bytes());
                let mut batch = writer.db.batch();
                batch.insert(&self.chunks, key, &buffer[..size]);
                batch
                    .commit()
                    .stop_on_failure(&self.writer.failures, LocalDatabaseOperation::Write)
                    .map_err(|cause| {
                        Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
                    })?;
                offset = offset
                    .checked_add(u64::try_from(size).verified("bounded chunk fits"))
                    .ok_or(RuntimePersistenceError::InvalidCheckpointChunks)?;
            }
            check()?;
            check_checkpoint_end(&mut reader, hasher.finalize(), metadata)?;
            if matches!(mode, PersistMode::SyncAll) {
                writer.persist(mode)?;
            }
            writer.select_header(
                &placement_key,
                current,
                metadata.revision(),
                StoredCheckpoint::Segmented(metadata).encode()?,
                Some(metadata),
            )?;
            writer.persist(mode)
        })
    }
}

/// Verify the artifact's digest and that the advertised bytes were its whole contents.
/// Non-security BLAKE3: matches the bytes read against the local checkpoint's recorded checksum.
fn check_checkpoint_end(
    reader: &mut impl Read,
    digest: blake3::Hash,
    metadata: CheckpointMetadata,
) -> error_stack::Result<(), RuntimePersistenceError> {
    if digest.as_bytes() == &metadata.digest
        && reader
            .read(&mut [0])
            .change_context(RuntimePersistenceError::RestoreRead)?
            == 0
    {
        return Ok(());
    }
    Err(Report::new(
        RuntimePersistenceError::InvalidCheckpointChunks,
    ))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(super) mod tests {
    use std::io::Cursor;

    use nervix_models::SettingDefinition as _;

    use super::*;
    use crate::runtime::RestoreStagingMaxBytes;

    fn metadata(revision: u64, bytes: &[u8]) -> CheckpointMetadata {
        CheckpointMetadata {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: revision,
            length: u64::try_from(bytes.len()).verified("fixture fits"),
            digest: *blake3::hash(bytes).as_bytes(),
        }
    }

    #[test]
    pub(in crate::runtime::state_store) fn materialized_periodic_streams_preserve_readers_retries_and_failed_publications()
     {
        let root = tempfile::tempdir().assured("store directory opens");
        let store = RuntimeStateStore::from_database(
            Database::builder(root.path())
                .open()
                .assured("database opens"),
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("store opens");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("orders").assured("domain parses"),
            kind: nervix_models::ModelKind::Relay,
            identifier: nervix_models::ModelName::parse("state").assured("relay parses"),
            state: RuntimeState::MaterializedRelay {
                schema: nervix_models::SchemaFingerprint::from_digest([7; 32]).materialized_at(37),
            },
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let initial = vec![7; 2 * RESTORE_STATE_CHUNK_BYTES + 17];
        store
            .checkpoint_stream_writer()
            .publish_checkpoint_stream(
                &placement,
                metadata(1, &initial),
                Cursor::new(&initial),
                || Ok(()),
            )
            .assured("a multi-chunk periodic snapshot publishes");
        let mut pinned = store
            .checkpoint_reader(&placement)
            .assured("reader opens")
            .assured("the published snapshot exists");
        let next = vec![13; RESTORE_STATE_CHUNK_BYTES + 31];
        let queued = store.checkpoint_stream_writer();
        store
            .checkpoint_stream_writer()
            .publish_checkpoint_stream(
                &placement,
                metadata(2, &next),
                Cursor::new(&next),
                || Ok(()),
            )
            .assured("a newer periodic snapshot publishes");
        queued
            .publish_checkpoint_stream(
                &placement,
                metadata(1, &initial),
                Cursor::new(&initial),
                || Ok(()),
            )
            .assured("an older queued writer is inert");
        store
            .checkpoint_stream_writer()
            .publish_checkpoint_stream(&placement, metadata(2, &next), Cursor::new(&[]), || Ok(()))
            .assured("an exact retry needs no data");
        let mut actual = Vec::new();
        pinned
            .read_to_end(&mut actual)
            .assured("the pinned reader finishes");
        assert_eq!(actual, initial);
        for (bytes, descriptor) in [
            (next[..3].to_vec(), metadata(3, &next)),
            (vec![1; next.len()], metadata(3, &next)),
            ([next.as_slice(), &[1]].concat(), metadata(3, &next)),
        ] {
            assert!(
                store
                    .checkpoint_stream_writer()
                    .publish_checkpoint_stream(
                        &placement,
                        descriptor,
                        Cursor::new(bytes),
                        || Ok(()),
                    )
                    .is_err()
            );
        }
        let mut checks = 0;
        assert!(
            store
                .checkpoint_stream_writer()
                .publish_checkpoint_stream(
                    &placement,
                    metadata(3, &next),
                    Cursor::new(&next),
                    || {
                        checks += 1;
                        if checks == 3 {
                            Err(Report::new(RuntimePersistenceError::RestoreRead))
                        } else {
                            Ok(())
                        }
                    },
                )
                .is_err()
        );
        let mut actual = Vec::new();
        store
            .checkpoint_reader(&placement)
            .assured("reader opens")
            .assured("checkpoint exists")
            .read_to_end(&mut actual)
            .assured("published data reads");
        assert_eq!(actual, next);
        let queued_namespace = store.checkpoint_stream_writer();
        let authority = nervix_models::RestoreStateAuthority {
            leader: nervix_models::ClusterNodeName::parse("restored-1").assured("node parses"),
            term: 4,
            execution: nervix_models::CommandExecutionReference::parse("periodic-reader")
                .assured("reference parses"),
            mutation_revision: 11,
            generation: 19,
        };
        let next = vec![17; 100];
        store
            .stage_restored_checkpoint(
                &authority,
                &placement,
                metadata(1, &next),
                Cursor::new(&next),
                || Ok(()),
            )
            .assured("a complete restore generation stages");
        store
            .publish_restored_state(
                &placement.domain,
                &authority,
                nervix_interconnect::backup::RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: 100,
                },
                || Ok(()),
            )
            .assured("the restore generation publishes");
        queued_namespace
            .publish_checkpoint_stream(&placement, metadata(99, &initial), Cursor::new(&[]), || {
                Ok(())
            })
            .assured("a writer selected before restore cannot overwrite the new namespace");
        drop(pinned);
        drop(queued);
        drop(queued_namespace);
        drop(store);
        let store = RuntimeStateStore::from_database(
            Database::builder(root.path())
                .open()
                .assured("database reopens"),
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("store reopens");
        let mut actual = Vec::new();
        store
            .checkpoint_reader(&placement)
            .assured("reader opens")
            .assured("checkpoint exists")
            .read_to_end(&mut actual)
            .assured("durable data reads");
        assert_eq!(actual, next);
    }
}
