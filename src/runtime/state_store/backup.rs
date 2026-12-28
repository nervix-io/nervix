//! The store operations a backup cut and a restore installation use for one domain.
//!
//! Layer: infrastructure.
//! - **Owns.** Reading one published generation, streaming restore checkpoints into an invisible
//!   namespace and durably selecting its complete inventory.
//! - **Depends on.** Typed placement encoding, bounded generation storage and Fjall snapshots.
//! - **Must not know.** Archive records, consensus authority grants or client restore options.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "backup views and bounded restore storage jobs run as admitted lifecycle work"
    )
)]

use std::io::Read;

use nervix_interconnect::backup::RestoreStateInventory;
use nervix_models::{LocalDatabaseOperation, RestoreStateAuthority};

use super::{generation::*, *};

/// One domain's stored checkpoints of the selected kinds, listed from one database snapshot. The
/// listing requests only keys and lengths: a checkpoint value is requested through the same
/// snapshot when its owner opens it, and one the cut does not archive is never requested.
pub(in crate::runtime) struct BackupCheckpointView {
    pub(in crate::runtime) checkpoints: Vec<checkpoint_reader::ListedCheckpoint>,
}

#[derive(Debug, PartialEq, Archive, RkyvSerialize, RkyvDeserialize)]
struct StagedRestoreCheckpoint {
    authority: RestoreStateAuthority,
    metadata: CheckpointMetadata,
}

#[derive(Debug, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
struct RestorePublication {
    authority: RestoreStateAuthority,
    inventory: RestoreStateInventory,
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the storage owner supplies one immutable Fjall snapshot view")
)]
fn publication(
    failures: &StoreFailures,
    view: &impl Readable,
    publications: &Keyspace,
    domain: &DomainName,
) -> error_stack::Result<Option<RestorePublication>, RuntimePersistenceError> {
    let Some(raw) = view
        .get(publications, domain.as_str().as_bytes())
        .stop_on_failure(failures, LocalDatabaseOperation::Read)
        .map_err(|cause| Report::new(cause).change_context(RuntimePersistenceError::ReadValue))?
    else {
        return Ok(None);
    };
    let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
    aligned.extend_from_slice(&raw);
    let record = rkyv::from_bytes::<RestorePublication, rkyv::rancor::Error>(&aligned)
        .change_context(RuntimePersistenceError::DecodeState)?;
    Ok(Some(record))
}

fn active_namespace(
    failures: &StoreFailures,
    view: &impl Readable,
    publications: &Keyspace,
    domain: &DomainName,
) -> error_stack::Result<StateNamespace, RuntimePersistenceError> {
    match publication(failures, view, publications, domain)? {
        Some(record) => Ok(StateNamespace::Restored(record.authority.generation)),
        None => Ok(StateNamespace::Initial),
    }
}

impl LatestSnapshotWriter {
    /// The namespace that holds `domain`'s selected checkpoints, as `view` sees the store.
    pub(super) fn active_namespace(
        &self,
        view: &impl Readable,
        domain: &DomainName,
    ) -> error_stack::Result<StateNamespace, RuntimePersistenceError> {
        active_namespace(&self.failures, view, &self.restore_publications, domain)
    }
}

impl RuntimeStateStore {
    /// The namespace that holds `domain`'s selected checkpoints, as `view` sees the store.
    pub(super) fn active_namespace(
        &self,
        view: &impl Readable,
        domain: &DomainName,
    ) -> error_stack::Result<StateNamespace, RuntimePersistenceError> {
        active_namespace(&self.failures, view, &self.restore_publications, domain)
    }

    fn check_restore_authority(
        &self,
        domain: &DomainName,
        authority: &RestoreStateAuthority,
    ) -> error_stack::Result<Option<RestorePublication>, RuntimePersistenceError> {
        let published = publication(
            &self.failures,
            &self.db.snapshot(),
            &self.restore_publications,
            domain,
        )?;
        if let Some(record) = &published
            && record.authority != *authority
            && record.authority.generation >= authority.generation
        {
            return Err(Report::new(RuntimePersistenceError::RestoreGeneration {
                requested: authority.generation,
                published: record.authority.generation,
            }));
        }
        Ok(published)
    }

    /// The completed receipt and checkpoint header are committed only after every bounded chunk
    /// has arrived and its digest matches. The active namespace remains unchanged throughout.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted storage owner supplies a synchronous file or \
                                   slice reader and checks cancellation between bounded chunks")
    )]
    /// Non-security BLAKE3: checks restored checkpoint bytes; restore authority is separate.
    pub(in crate::runtime) fn stage_restored_checkpoint(
        &self,
        authority: &RestoreStateAuthority,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        mut reader: impl Read,
        mut check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let outcome = self.latest_snapshot_writer().with_installation(|| {
            check()?;
            if self
                .check_restore_authority(&placement.domain, authority)?
                .is_some_and(|record| record.authority == *authority)
            {
                return Ok(());
            }
            let CheckpointMetadata {
                lsm: _,
                length,
                digest,
                ..
            } = metadata;
            let checkpoint = StoredCheckpoint::Segmented(metadata);
            let placement_key = StateNamespace::Restored(authority.generation).key(placement)?;
            let header = checkpoint.encode()?;
            let receipt = StagedRestoreCheckpoint {
                authority: authority.clone(),
                metadata,
            };
            let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&receipt)
                .change_context(RuntimePersistenceError::EncodeState)?;
            if encoded.len() > RESTORE_STATE_CHUNK_BYTES {
                return Err(Report::new(
                    RuntimePersistenceError::CheckpointPlacementTooLarge,
                ));
            }
            let receipt_key = placement_key.clone();
            // An earlier attempt at this checkpoint is about to be removed, whole or cut short,
            // and nothing tells how much of it there is.
            if self.holds_staged_attempt(&placement_key)? {
                self.restore_staging_usage.forget();
            }
            // A failed retry cannot leave the receipt of a different byte stream marked complete.
            self.restore_staging
                .remove(&receipt_key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
                })?;
            let mut all_chunks = placement_key.clone();
            all_chunks.push(0);
            self.latest
                .remove(&placement_key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
                })?;
            remove_bounded(
                &self.failures,
                &self.db,
                &self.lsm_index,
                &all_chunks,
                |_| Ok(true),
                &mut check,
            )?;
            remove_bounded(
                &self.failures,
                &self.db,
                &self.checkpoint_chunks,
                &all_chunks,
                |_| Ok(true),
                &mut check,
            )?;
            let staged = self.admit_restore_checkpoint(
                &placement_key,
                metadata,
                header.len(),
                encoded.len(),
                &mut check,
            )?;
            // From its first chunk until its receipt is committed this checkpoint is entries no
            // measurement accounts for, and a write cut short leaves them behind.
            self.restore_staging_usage.forget();
            let prefix = chunk_prefix(&placement_key, &metadata);
            let mut buffer = vec![0; RESTORE_STATE_CHUNK_BYTES];
            let mut offset = 0_u64;
            let mut hasher = blake3::Hasher::new();
            while offset < length {
                check()?;
                let size = usize::try_from(
                    (length - offset)
                        .min(u64::try_from(buffer.len()).verified("bounded buffer fits")),
                )
                .verified("a bounded chunk fits the address space");
                reader
                    .read_exact(&mut buffer[..size])
                    .change_context(RuntimePersistenceError::RestoreRead)?;
                hasher.update(&buffer[..size]);
                let mut key = prefix.clone();
                key.extend_from_slice(&offset.to_be_bytes());
                let mut batch = self.db.batch();
                batch.insert(&self.checkpoint_chunks, key, &buffer[..size]);
                batch
                    .commit()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                    .map_err(|cause| {
                        Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
                    })?;
                offset = offset
                    .checked_add(u64::try_from(size).verified("bounded chunk fits"))
                    .ok_or(RuntimePersistenceError::InvalidCheckpointChunks)?;
            }
            check()?;
            if hasher.finalize().as_bytes() != &digest {
                return Err(Report::new(
                    RuntimePersistenceError::InvalidCheckpointChunks,
                ));
            }
            let mut batch = self.db.batch();
            batch.insert(&self.latest, placement_key.clone(), header);
            batch.insert(
                &self.lsm_index,
                super::generation::revision_index_key(&placement_key, metadata.revision()),
                placement_key,
            );
            batch.insert(&self.restore_staging, receipt_key, encoded.to_vec());
            batch
                .commit()
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
                })?;
            // The admitted footprint is exactly the keys and values written above.
            self.restore_staging_usage.keep(staged);
            Ok(())
        });
        // Whatever the outcome, what the restore namespaces hold changed: a whole sweep is owed.
        self.staging_signals.sweep_owed();
        outcome
    }

    /// Whether an earlier attempt left anything staged under `placement_key`: a receipt, a header,
    /// or index and chunk entries.
    fn holds_staged_attempt(
        &self,
        placement_key: &[u8],
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        for whole in [&self.restore_staging, &self.latest] {
            if whole
                .contains_key(placement_key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                .change_context(RuntimePersistenceError::ReadValue)?
            {
                return Ok(true);
            }
        }
        let mut entries = placement_key.to_vec();
        entries.push(0);
        for prefixed in [&self.lsm_index, &self.checkpoint_chunks] {
            if let Some(entry) = prefixed.prefix(&entries).next() {
                entry
                    .key()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .change_context(RuntimePersistenceError::ReadValue)?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn validate_restore_inventory(
        &self,
        domain: &DomainName,
        authority: &RestoreStateAuthority,
        expected: RestoreStateInventory,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let view = self.db.snapshot();
        let mut inventory = RestoreStateInventory::default();
        let namespace = StateNamespace::Restored(authority.generation);
        for item in view.prefix(&self.restore_staging, namespace.prefix(domain)) {
            check()?;
            let (key, raw) = item
                .into_inner()
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                .map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
                })?;
            if raw.len() > RESTORE_STATE_CHUNK_BYTES {
                return Err(Report::new(
                    RuntimePersistenceError::CheckpointPlacementTooLarge,
                ));
            }
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
            aligned.extend_from_slice(&raw);
            let receipt =
                rkyv::from_bytes::<StagedRestoreCheckpoint, rkyv::rancor::Error>(&aligned)
                    .change_context(RuntimePersistenceError::DecodeState)?;
            if receipt.authority != *authority {
                return Err(Report::new(
                    RuntimePersistenceError::InvalidCheckpointChunks,
                ));
            }
            let (stored_namespace, _) = physical_placement(&key)?;
            if stored_namespace != namespace {
                return Err(Report::new(
                    RuntimePersistenceError::InvalidCheckpointChunks,
                ));
            }
            let placement_key = key;
            let Some(raw) = view
                .get(&self.latest, &placement_key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                .map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
                })?
            else {
                return Err(Report::new(
                    RuntimePersistenceError::InvalidCheckpointChunks,
                ));
            };
            let checkpoint = StoredCheckpoint::decode(&raw)?;
            if checkpoint != StoredCheckpoint::Segmented(receipt.metadata) {
                return Err(Report::new(
                    RuntimePersistenceError::InvalidCheckpointChunks,
                ));
            }
            visit_chunks(
                &self.failures,
                &view,
                &self.checkpoint_chunks,
                &placement_key,
                &checkpoint,
                |_| check(),
            )?;
            inventory.checkpoints = inventory
                .checkpoints
                .checked_add(1)
                .ok_or(RuntimePersistenceError::ReadValue)?;
            inventory.payload_bytes = inventory
                .payload_bytes
                .checked_add(receipt.metadata.length)
                .ok_or(RuntimePersistenceError::ReadValue)?;
        }
        let mut headers = 0_u64;
        for item in view.prefix(&self.latest, namespace.prefix(domain)) {
            check()?;
            item.key()
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                .map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
                })?;
            headers = headers
                .checked_add(1)
                .ok_or(RuntimePersistenceError::ReadValue)?;
        }
        if inventory != expected || headers != expected.checkpoints {
            return Err(StoredStateIssue::StagedInventoryDiffers.decode_failure());
        }
        Ok(())
    }

    /// Namespace data is synchronized before selecting it. The single pointer record is then
    /// synchronized before cleanup or runtime handle clearing. Retried publication selects no new
    /// data, and repeats durability and bounded cleanup under exactly the same authority.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted lifecycle storage caller checks cancellation \
                                   between bounded publication units")
    )]
    pub(in crate::runtime) fn publish_restored_state(
        &self,
        domain: &DomainName,
        authority: &RestoreStateAuthority,
        expected: RestoreStateInventory,
        mut check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let outcome = self.latest_snapshot_writer().with_installation(|| {
            check()?;
            // Selecting this generation ends its place in unpublished staging, and the cleanup
            // below removes what the selection supersedes. Either can be cut short.
            self.restore_staging_usage.forget();
            match self.check_restore_authority(domain, authority)? {
                Some(record) if record.authority == *authority => {
                    if record.inventory != expected {
                        return Err(Report::new(
                            RuntimePersistenceError::InvalidCheckpointChunks,
                        ));
                    }
                }
                _ => {
                    self.validate_restore_inventory(domain, authority, expected, &mut check)?;
                    self.db
                        .persist(PersistMode::SyncAll)
                        .stop_on_failure(&self.failures, LocalDatabaseOperation::Sync)
                        .map_err(|cause| {
                            Report::new(cause).change_context(RuntimePersistenceError::Synchronize)
                        })?;
                    check()?;
                    let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&RestorePublication {
                        authority: authority.clone(),
                        inventory: expected,
                    })
                    .change_context(RuntimePersistenceError::EncodeState)?;
                    let mut batch = self.db.batch();
                    batch.insert(
                        &self.restore_publications,
                        domain.as_str().as_bytes(),
                        encoded.to_vec(),
                    );
                    batch
                        .commit()
                        .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                        .map_err(|cause| {
                            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
                        })?;
                }
            }
            // A cancellation or failure after pointer commit leaves START closed. Retry makes
            // that same publication durable before any handle can attach to it.
            self.db
                .persist(PersistMode::SyncAll)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Sync)
                .map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::Synchronize)
                })?;
            check()?;
            self.clean_published_restore(domain, authority.generation, &mut check)
        });
        // Whatever the outcome, what the restore namespaces hold changed: a whole sweep is owed.
        self.staging_signals.sweep_owed();
        outcome
    }

    fn clean_published_restore(
        &self,
        domain: &DomainName,
        generation: u64,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let prefix = domain_prefix(domain);
        for keyspace in [&self.latest, &self.lsm_index, &self.checkpoint_chunks] {
            remove_bounded(
                &self.failures,
                &self.db,
                keyspace,
                &prefix,
                |key| {
                    let (namespace, _) = physical_namespace(key)?;
                    Ok(namespace.obsolete_at(generation))
                },
                check,
            )?;
        }
        remove_bounded(
            &self.failures,
            &self.db,
            &self.restore_staging,
            &prefix,
            |key| {
                let (namespace, _) = physical_namespace(key)?;
                match namespace {
                    StateNamespace::Restored(value) => Ok(value <= generation),
                    StateNamespace::Initial => {
                        Err(Report::new(RuntimePersistenceError::InvalidStorageFormat))
                    }
                }
            },
            check,
        )?;
        Ok(())
    }

    /// Read size descriptors for known placements from one view without walking a domain's branch
    /// checkpoints. A segmented value contributes its declared body length.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the backup owner supplies at most two unparametrized \
                                   metadata placements per scheduled primary unit")
    )]
    pub(in crate::runtime) fn largest_backup_checkpoint_bytes(
        &self,
        domain: &DomainName,
        placements: impl Iterator<Item = RuntimeStatePlacement>,
        cancellation: &nervix_execution::Cancellation,
    ) -> error_stack::Result<Option<u64>, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace = self.active_namespace(&view, domain)?;
        let mut largest = None;
        for placement in placements {
            cancellation
                .check()
                .change_context(RuntimePersistenceError::Cancelled)?;
            let key = namespace.key(&placement)?;
            let Some(item) = view
                .range(&self.latest, key.as_slice()..=key.as_slice())
                .next()
            else {
                continue;
            };
            let raw_bytes = item
                .size()
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                .change_context(RuntimePersistenceError::ReadValue)?;
            let (_, stored) = physical_placement(&key)?;
            let checkpoint = checkpoint_reader::ListedCheckpoint::new(
                stored,
                view.clone(),
                self.latest.clone(),
                self.checkpoint_chunks.clone(),
                key,
                raw_bytes,
                self.failures.clone(),
            );
            let bytes = checkpoint.stored_bytes()?;
            largest = largest.max(Some(bytes));
        }
        Ok(largest)
    }

    /// The current checkpoints of `domain` that hold state of one of `kinds`, in key order, read
    /// from the keys of those kinds alone.
    ///
    /// The active pointer, checkpoint headers and every listed checkpoint's chunks share this one
    /// view.
    pub(in crate::runtime) fn snapshot_backup_domain(
        &self,
        domain: &DomainName,
        kinds: &[RuntimeStateKind],
    ) -> error_stack::Result<BackupCheckpointView, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace = self.active_namespace(&view, domain)?;
        // One kind's keys lie together, and the kinds follow each other in the order of their
        // stored tags.
        let mut selected = kinds.to_vec();
        selected.sort_unstable_by_key(|kind| u8::from(*kind));
        selected.dedup();
        let mut checkpoints = Vec::new();
        for kind in selected {
            let prefix = namespace.kind_prefix(domain, kind);
            // Both iterators traverse the same immutable view in key order. The first requests
            // only keys, and the second requests each stored size without requesting its value.
            for (key_item, size_item) in view
                .prefix(&self.latest, &prefix)
                .zip(view.prefix(&self.latest, &prefix))
            {
                let key = key_item
                    .key()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .map_err(|cause| {
                        Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
                    })?;
                let (_, stored) = physical_placement(&key)?;
                let raw_bytes = size_item
                    .size()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .map_err(|cause| {
                        Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
                    })?;
                checkpoints.push(checkpoint_reader::ListedCheckpoint::new(
                    stored,
                    view.clone(),
                    self.latest.clone(),
                    self.checkpoint_chunks.clone(),
                    key.to_vec(),
                    raw_bytes,
                    self.failures.clone(),
                ));
            }
        }
        Ok(BackupCheckpointView { checkpoints })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::SettingDefinition as _;

    use super::*;
    use crate::runtime::RestoreStagingMaxBytes;

    /// One fresh diagnostic test process installs the detector before constructing any store or
    /// executor locks, then exercises the same production owners as the ordinary regressions.
    #[cfg(feature = "deloxide")]
    #[test]
    fn deloxide_restore_storage() {
        let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
            .map(nervix_deadlock::EvidenceDirectory::new);
        nervix_deadlock::DiagnosticRun::start(directory)
            .assured("the diagnostic storage process starts its detector once");
        bolero_restore_staging_and_publication_records_round_trip();
        restore_publication_keeps_partition_checkpoints_distinct();
        incomplete_and_corrupt_staging_preserve_the_complete_published_state();
        a_durable_generation_is_retryable_and_fences_stale_installations_after_reopen();
        domain_view_keeps_current_state_kinds_and_empty_restore_leaves_other_domains();
        cancellation_on_both_sides_of_publication_preserves_complete_snapshot_views();
        a_queued_checkpoint_writer_is_fenced_by_its_selected_namespace();
        super::super::checkpoint_reader::tests::a_materialized_reader_retains_its_generation_across_publication_and_queued_writes();
        super::super::checkpoint_reader::tests::current_checkpoint_readers_validate_chunks_lengths_and_digests();
        super::super::checkpoint_reader::tests::inline_and_empty_current_checkpoints_read_without_a_segment_allocation();
        super::super::checkpoint_stream::tests::materialized_periodic_streams_preserve_readers_retries_and_failed_publications();
        chunk_corruption_cannot_select_an_incomplete_generation();
        cleanup_commits_bounded_batches_across_many_checkpoint_keys();
        interrupted_cleanup_retains_future_staging_and_retries_the_published_generation();
        a_guest_larger_than_the_quiesce_budget_stages_and_publishes_in_one_fixed_reservation();
        a_missing_or_corrupt_required_format_marker_fails_to_open_the_current_store();
        malformed_current_namespace_keys_and_oversize_placements_fail_at_the_storage_boundary();
        super::super::tests::diagnostic_installation_writers_and_purges();
        super::super::maintenance::tests::diagnostic_restore_reclamation();
    }

    #[derive(Debug, bolero::TypeGenerator)]
    struct StoredRestoreCase {
        term: u64,
        revision: u64,
        generation: u64,
        byte: u8,
        length: u8,
    }

    #[test]
    fn bolero_restore_staging_and_publication_records_round_trip() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(128)
            .with_type::<StoredRestoreCase>()
            .for_each(|case| {
                let mut authority = authority();
                authority.term = case.term.max(1);
                authority.mutation_revision = case.revision.max(1);
                authority.generation = case.generation.max(1);
                let staged = StagedRestoreCheckpoint {
                    authority: authority.clone(),
                    metadata: CheckpointMetadata {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: case.revision,
                        length: u64::from(case.length),
                        digest: *blake3::hash(&vec![case.byte; usize::from(case.length)])
                            .as_bytes(),
                    },
                };
                let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&staged)
                    .assured("the staged current checkpoint encodes");
                assert_eq!(
                    rkyv::from_bytes::<StagedRestoreCheckpoint, rkyv::rancor::Error>(&bytes)
                        .assured("the staged current checkpoint decodes"),
                    staged
                );
                let mut stored_placement = placement(
                    "orders",
                    RuntimeState::WasmProcessor {
                        schema: SchemaFingerprint::from_digest([case.byte; 32]),
                        generation: WasmStateGeneration::try_from(case.generation.max(1))
                            .assured("a positive guest generation is valid"),
                    },
                );
                if case.length % 2 == 0 {
                    stored_placement.branch_key = Some(
                        BranchKey::from_fields([(
                            nervix_models::FieldName::parse("tenant")
                                .assured("the field name is valid"),
                            crate::runtime::RuntimeValue::String(format!("tenant-{}", case.byte)),
                        )])
                        .assured("the typed branch key is nonempty"),
                    );
                }
                for namespace in [
                    StateNamespace::Initial,
                    StateNamespace::Restored(authority.generation),
                ] {
                    let key = namespace
                        .key(&stored_placement)
                        .assured("the placement encoding is bounded");
                    let (decoded_namespace, decoded_placement) =
                        physical_placement(&key).assured("the current namespace key decodes");
                    assert_eq!(decoded_namespace, namespace);
                    let (_, logical_key) = physical_namespace(&key)
                        .assured("the physical key retains its complete logical placement");
                    assert_eq!(logical_key, stored_placement.as_storage_key());
                    assert_eq!(decoded_placement.state, stored_placement.state);
                    assert_eq!(decoded_placement.kind, stored_placement.kind);
                    assert_eq!(decoded_placement.identifier, stored_placement.identifier);
                    assert_eq!(
                        decoded_placement.branch,
                        stored_placement
                            .branch_key
                            .as_ref()
                            .map(BranchKey::fingerprint)
                    );
                }
                for checkpoint in [
                    StoredCheckpoint::Inline(PersistedRuntimeStateEntry {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: case.revision,
                        payload: vec![case.byte; usize::from(case.length)],
                    }),
                    StoredCheckpoint::Segmented(CheckpointMetadata {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: case.revision,
                        length: u64::from(case.length),
                        digest: staged.metadata.digest,
                    }),
                ] {
                    let bytes = checkpoint
                        .encode()
                        .assured("the current checkpoint shape encodes");
                    let mut unaligned = vec![0];
                    unaligned.extend_from_slice(&bytes);
                    assert_eq!(
                        StoredCheckpoint::decode(&unaligned[1..])
                            .assured("the current checkpoint decodes from an unaligned view"),
                        checkpoint
                    );
                }
                let published = RestorePublication {
                    authority,
                    inventory: RestoreStateInventory {
                        checkpoints: case.revision,
                        payload_bytes: u64::from(case.length),
                    },
                };
                let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&published)
                    .assured("the current publication encodes");
                assert_eq!(
                    rkyv::from_bytes::<RestorePublication, rkyv::rancor::Error>(&bytes)
                        .assured("the current publication decodes"),
                    published
                );
            });
    }

    impl RuntimeStateStore {
        fn stage_checkpoint(
            &self,
            authority: &RestoreStateAuthority,
            placement: &RuntimeStatePlacement,
            revision: u64,
            payload: &[u8],
        ) -> error_stack::Result<(), RuntimePersistenceError> {
            self.stage_restored_checkpoint(
                authority,
                placement,
                CheckpointMetadata {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: revision,
                    length: u64::try_from(payload.len()).verified("test payload fits"),
                    digest: *blake3::hash(payload).as_bytes(),
                },
                payload,
                || Ok(()),
            )
        }

        fn publish_checkpoint_set(
            &self,
            domain: &DomainName,
            authority: &RestoreStateAuthority,
            inventory: RestoreStateInventory,
        ) -> error_stack::Result<(), RuntimePersistenceError> {
            self.publish_restored_state(domain, authority, inventory, || Ok(()))
        }
    }

    fn authority() -> RestoreStateAuthority {
        RestoreStateAuthority {
            leader: ClusterNodeName::parse("node-1").assured("node is valid"),
            term: 4,
            execution: nervix_models::CommandExecutionReference::parse("restore-attempt")
                .assured("reference is valid"),
            mutation_revision: 11,
            generation: 19,
        }
    }

    fn placement(domain: &str, state: RuntimeState) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse(domain).assured("test domain is valid"),
            kind: if state.kind() == RuntimeStateKind::KafkaOffset {
                ModelKind::Ingestor
            } else {
                ModelKind::WasmProcessor
            },
            identifier: ModelName::parse("source").assured("test entity is valid"),
            state,
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        }
    }

    fn open_store(path: &std::path::Path) -> RuntimeStateStore {
        open_store_with_executor(path, Executor::default())
    }

    fn open_store_with_executor(path: &std::path::Path, executor: Executor) -> RuntimeStateStore {
        RuntimeStateStore::from_database(
            Database::builder(path).open().assured("database opens"),
            executor,
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("state store opens")
    }

    #[test]
    fn restore_publication_keeps_partition_checkpoints_distinct() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let mut first = placement("orders", RuntimeState::KafkaOffset);
        first.unit = nervix_models::Unit::partition(0);
        let mut second = first.clone();
        second.unit = nervix_models::Unit::partition(1);
        let authority = authority();
        store
            .stage_checkpoint(&authority, &first, 11, b"first")
            .assured("first partition stages");
        store
            .stage_checkpoint(&authority, &second, 12, b"second")
            .assured("second partition stages");
        store
            .publish_checkpoint_set(
                &first.domain,
                &authority,
                RestoreStateInventory {
                    checkpoints: 2,
                    payload_bytes: 11,
                },
            )
            .assured("both partitions publish");

        assert_eq!(
            store
                .latest_snapshot(&first)
                .assured("first partition reads")
                .assured("first partition exists")
                .payload,
            b"first"
        );
        assert_eq!(
            store
                .latest_snapshot(&second)
                .assured("second partition reads")
                .assured("second partition exists")
                .payload,
            b"second"
        );
    }

    #[test]
    fn incomplete_and_corrupt_staging_preserve_the_complete_published_state() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let offsets = placement("orders", RuntimeState::KafkaOffset);
        let guest = placement(
            "orders",
            RuntimeState::WasmProcessor {
                schema: SchemaFingerprint::from_digest([7; 32]),
                generation: WasmStateGeneration::FIRST,
            },
        );
        store
            .persist_latest_snapshot(&offsets, 90, b"previous-offset")
            .assured("offset persists");
        store
            .persist_latest_snapshot(&guest, 91, b"previous-guest")
            .assured("guest persists");
        let authority = authority();
        let expected = RestoreStateInventory {
            checkpoints: 2,
            payload_bytes: 19,
        };
        store
            .stage_checkpoint(&authority, &offsets, 10, b"new-offset")
            .assured("offset stages");
        assert!(
            store
                .publish_checkpoint_set(&domain, &authority, expected)
                .is_err()
        );
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("offset reads")
                .assured("offset exists")
                .payload,
            b"previous-offset"
        );
        assert_eq!(
            store
                .latest_snapshot(&guest)
                .assured("guest reads")
                .assured("guest exists")
                .payload,
            b"previous-guest"
        );
        let key = StateNamespace::Restored(authority.generation)
            .key(&guest)
            .assured("the placement encoding is bounded");
        store
            .restore_staging
            .insert(&key, b"invalid-checkpoint")
            .assured("damaged checkpoint stages");
        assert!(
            store
                .publish_checkpoint_set(&domain, &authority, expected)
                .is_err()
        );
        assert_eq!(
            store
                .latest_snapshot(&guest)
                .assured("guest reads")
                .assured("guest exists")
                .lsm,
            91
        );
        store
            .stage_checkpoint(&authority, &guest, 11, b"new-guest")
            .assured("guest stages");
        let previous = store.db.snapshot();
        store
            .publish_checkpoint_set(&domain, &authority, expected)
            .assured("complete generation publishes");
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("offset reads")
                .assured("offset exists")
                .payload,
            b"new-offset"
        );
        assert_eq!(
            store
                .latest_snapshot(&guest)
                .assured("guest reads")
                .assured("guest exists")
                .lsm,
            11
        );
        let prior_guest = previous
            .get(
                &store.latest,
                StateNamespace::Initial
                    .key(&guest)
                    .assured("the placement encoding is bounded"),
            )
            .assured("previous snapshot reads")
            .assured("previous guest exists");
        assert_eq!(
            read_checkpoint(
                &store.failures,
                &previous,
                &store.checkpoint_chunks,
                &StateNamespace::Initial
                    .key(&guest)
                    .assured("the placement encoding is bounded"),
                &prior_guest
            )
            .assured("previous guest decodes")
            .payload,
            b"previous-guest"
        );
        assert_eq!(store.lsm_index.prefix(domain_prefix(&domain)).count(), 2);
    }

    #[test]
    fn a_durable_generation_is_retryable_and_fences_stale_installations_after_reopen() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let offsets = placement("orders", RuntimeState::KafkaOffset);
        let authority = authority();
        let expected = RestoreStateInventory {
            checkpoints: 1,
            payload_bytes: 6,
        };
        store
            .stage_checkpoint(&authority, &offsets, 10, b"offset")
            .assured("offset stages");
        store
            .publish_checkpoint_set(&domain, &authority, expected)
            .assured("generation publishes");
        drop(store);
        let store = open_store(dir.path());
        store
            .publish_checkpoint_set(&domain, &authority, expected)
            .assured("publication retries after reopen");
        assert!(
            store
                .publish_checkpoint_set(&domain, &authority, RestoreStateInventory::default())
                .is_err()
        );
        store
            .stage_checkpoint(&authority, &offsets, 1, b"late-chunk")
            .assured("published staging retry has no effect");
        assert_eq!(
            store.restore_staging.len().assured("staging count reads"),
            0
        );
        let mut newer = authority.clone();
        newer.term += 1;
        newer.generation += 1;
        store
            .stage_checkpoint(&newer, &offsets, 12, b"new-offset")
            .assured("new generation stages");
        store
            .publish_checkpoint_set(
                &domain,
                &newer,
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: 10,
                },
            )
            .assured("new generation publishes");
        let Err(error) = store.stage_checkpoint(&authority, &offsets, 20, b"stale") else {
            panic!("stale staging must be fenced");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::RestoreGeneration { .. }
        ));
        let Err(error) = store.publish_checkpoint_set(&domain, &authority, expected) else {
            panic!("stale publication must be fenced");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::RestoreGeneration { .. }
        ));
        let mut competing = newer.clone();
        competing.leader = ClusterNodeName::parse("node-2").assured("node is valid");
        assert!(
            store
                .publish_checkpoint_set(&domain, &competing, expected)
                .is_err()
        );
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("offset reads")
                .assured("offset exists")
                .payload,
            b"new-offset"
        );
    }

    #[test]
    fn domain_view_keeps_current_state_kinds_and_empty_restore_leaves_other_domains() {
        let dir = tempfile::tempdir().assured("temporary state directory opens");
        let db = Database::builder(dir.path())
            .open()
            .assured("state database opens");
        let store = RuntimeStateStore::from_database(
            db,
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("runtime state store opens");
        let domain = DomainName::parse("orders").assured("test domain is valid");
        let schema = SchemaFingerprint::from_digest([4; 32]);
        let kafka = placement("orders", RuntimeState::KafkaOffset);
        let lifecycle = placement("orders", RuntimeState::BranchLru { schema });
        let wasm = placement(
            "orders",
            RuntimeState::WasmProcessor {
                schema,
                generation: WasmStateGeneration::FIRST,
            },
        );
        let unrelated_kind = placement("orders", RuntimeState::Deduplicator { schema });
        let materialized = placement(
            "orders",
            RuntimeState::MaterializedRelay {
                schema: schema.materialized_at(1),
            },
        );
        let other_domain = placement("billing", RuntimeState::KafkaOffset);
        for (placement, lsm) in [
            (&kafka, 5),
            (&lifecycle, 3),
            (&wasm, 7),
            (&unrelated_kind, 9),
            (&materialized, 13),
            (&other_domain, 11),
        ] {
            store
                .persist_latest_snapshot(placement, lsm, b"current")
                .assured("checkpoint persists");
        }
        store
            .persist_latest_snapshot(&kafka, 2, b"late-periodic-write")
            .assured("an earlier periodic write completes");
        let view = store
            .snapshot_backup_domain(
                &domain,
                &[
                    RuntimeStateKind::WasmProcessor,
                    RuntimeStateKind::KafkaOffset,
                    RuntimeStateKind::BranchLru,
                    RuntimeStateKind::MaterializedRelay,
                ],
            )
            .assured("one database view opens");
        let mut listed = std::collections::BTreeMap::new();
        for checkpoint in view.checkpoints {
            let kind = checkpoint.placement.state.kind();
            assert!(
                listed.insert(u8::from(kind), checkpoint).is_none(),
                "each selected kind is listed once"
            );
        }
        let mut selected = [
            RuntimeStateKind::WasmProcessor,
            RuntimeStateKind::KafkaOffset,
            RuntimeStateKind::BranchLru,
            RuntimeStateKind::MaterializedRelay,
        ]
        .map(u8::from);
        selected.sort_unstable();
        assert_eq!(
            listed.keys().copied().collect::<Vec<_>>(),
            selected,
            "the selected kinds of the domain are listed and the unselected one is not"
        );
        store
            .publish_checkpoint_set(&domain, &authority(), RestoreStateInventory::default())
            .assured("restored target purges");
        assert!(
            store
                .snapshot_backup_domain(
                    &domain,
                    &[
                        RuntimeStateKind::WasmProcessor,
                        RuntimeStateKind::KafkaOffset,
                        RuntimeStateKind::BranchLru,
                        RuntimeStateKind::MaterializedRelay
                    ]
                )
                .assured("purged domain view opens")
                .checkpoints
                .is_empty()
        );
        // Each listed checkpoint is read only now, after the purge, through the listing's view.
        let offsets = listed
            .get(&u8::from(RuntimeStateKind::KafkaOffset))
            .assured("the Kafka checkpoint is listed")
            .read_entry()
            .assured("publication cleanup cannot change a listed checkpoint");
        assert_eq!(offsets.lsm, 5, "the newer revision survived the late write");
        assert_eq!(offsets.payload, b"current");
        let captured = listed
            .remove(&u8::from(RuntimeStateKind::MaterializedRelay))
            .assured("the materialized checkpoint is listed");
        assert_eq!(captured.placement.identifier, materialized.identifier);
        let mut reader = captured
            .open()
            .assured("the materialized checkpoint retains its database view");
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut bytes)
            .assured("publication cleanup cannot change the selected materialized checkpoint");
        assert_eq!(bytes, b"current");
        let aligned = listed
            .get(&u8::from(RuntimeStateKind::BranchLru))
            .assured("the lifecycle checkpoint is listed")
            .read_aligned(|| Ok(()))
            .assured("an inline checkpoint reads into alignment");
        assert_eq!(aligned.lsm, 3);
        assert_eq!(aligned.payload.as_slice(), b"current");
        assert_eq!(
            store
                .latest_snapshot(&other_domain)
                .assured("unrelated domain remains readable")
                .assured("unrelated checkpoint remains")
                .lsm,
            11
        );
    }

    #[test]
    fn cancellation_on_both_sides_of_publication_preserves_complete_snapshot_views() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let offsets = placement("orders", RuntimeState::KafkaOffset);
        store
            .persist_latest_snapshot(&offsets, 90, b"previous")
            .assured("checkpoint persists");
        let previous = store.db.snapshot();
        let authority = authority();
        store
            .stage_checkpoint(&authority, &offsets, 10, b"complete")
            .assured("checkpoint stages");
        let expected = RestoreStateInventory {
            checkpoints: 1,
            payload_bytes: 8,
        };
        let mut checks = 0;
        let result = store.publish_restored_state(&domain, &authority, expected, || {
            checks += 1;
            if checks == 3 {
                return Err(Report::new(RuntimePersistenceError::Cancelled));
            }
            Ok(())
        });
        let Err(error) = result else {
            panic!("validation must be cancelled");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::Cancelled
        ));
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("checkpoint reads")
                .assured("checkpoint exists")
                .payload,
            b"previous"
        );
        let result = store.publish_restored_state(&domain, &authority, expected, || {
            if store.active_namespace(&store.db.snapshot(), &domain)?
                == StateNamespace::Restored(authority.generation)
            {
                return Err(Report::new(RuntimePersistenceError::Cancelled));
            }
            Ok(())
        });
        let Err(error) = result else {
            panic!("work must be cancelled after durable selection");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::Cancelled
        ));
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("published checkpoint reads")
                .assured("checkpoint exists")
                .payload,
            b"complete"
        );
        store
            .publish_checkpoint_set(&domain, &authority, expected)
            .assured("the same authority retries cleanup");
        let raw = previous
            .get(
                &store.latest,
                StateNamespace::Initial
                    .key(&offsets)
                    .assured("the placement encoding is bounded"),
            )
            .assured("prior view reads")
            .assured("prior checkpoint exists");
        assert_eq!(
            read_checkpoint(
                &store.failures,
                &previous,
                &store.checkpoint_chunks,
                &StateNamespace::Initial
                    .key(&offsets)
                    .assured("the placement encoding is bounded"),
                &raw
            )
            .assured("prior complete view decodes")
            .payload,
            b"previous"
        );
        drop(previous);
        drop(store);
        let store = open_store(dir.path());
        store
            .publish_checkpoint_set(&domain, &authority, expected)
            .assured("durable selection retries after restart");
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("checkpoint reads after restart")
                .assured("checkpoint exists")
                .payload,
            b"complete"
        );
    }

    #[test]
    fn a_queued_checkpoint_writer_is_fenced_by_its_selected_namespace() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let offsets = placement("orders", RuntimeState::KafkaOffset);
        let queued_writer = store.latest_snapshot_writer();
        let authority = authority();
        store
            .stage_checkpoint(&authority, &offsets, 10, b"complete")
            .assured("checkpoint stages");
        store
            .publish_checkpoint_set(
                &domain,
                &authority,
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: 8,
                },
            )
            .assured("generation publishes");
        queued_writer
            .write_latest_snapshot(&offsets, 99, b"queued")
            .assured("the queued writer finishes against its own namespace");
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("selected checkpoint reads")
                .assured("checkpoint exists")
                .payload,
            b"complete"
        );
        store
            .persist_latest_snapshot(&offsets, 11, b"live")
            .assured("a current writer advances the selected namespace");
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("current checkpoint reads")
                .assured("checkpoint exists"),
            PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 11,
                payload: b"live".to_vec()
            }
        );
    }

    #[test]
    fn chunk_corruption_cannot_select_an_incomplete_generation() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let offsets = placement("orders", RuntimeState::KafkaOffset);
        store
            .persist_latest_snapshot(&offsets, 90, b"previous")
            .assured("checkpoint persists");
        let authority = authority();
        store
            .stage_checkpoint(&authority, &offsets, 10, b"complete")
            .assured("checkpoint stages");
        let mut key = chunk_prefix(
            &StateNamespace::Restored(authority.generation)
                .key(&offsets)
                .assured("the placement encoding is bounded"),
            &CheckpointMetadata {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 10,
                length: 8,
                digest: *blake3::hash(b"complete").as_bytes(),
            },
        );
        key.extend_from_slice(&0_u64.to_be_bytes());
        store
            .checkpoint_chunks
            .insert(&key, b"altered!")
            .assured("one current chunk is corrupted");
        let Err(error) = store.publish_checkpoint_set(
            &domain,
            &authority,
            RestoreStateInventory {
                checkpoints: 1,
                payload_bytes: 8,
            },
        ) else {
            panic!("a corrupted chunk cannot publish");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::InvalidCheckpointChunks
        ));
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("selected checkpoint reads")
                .assured("checkpoint exists")
                .payload,
            b"previous"
        );
        store
            .stage_checkpoint(&authority, &offsets, 10, b"complete")
            .assured("the checkpoint can be restaged exactly");
        store
            .publish_checkpoint_set(
                &domain,
                &authority,
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: 8,
                },
            )
            .assured("the verified generation publishes");
        assert_eq!(
            store
                .latest_snapshot(&offsets)
                .assured("selected checkpoint reads")
                .assured("checkpoint exists")
                .payload,
            b"complete"
        );
    }

    #[test]
    fn cleanup_commits_bounded_batches_across_many_checkpoint_keys() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let authority = authority();
        for index in 0..600 {
            let mut checkpoint = placement("orders", RuntimeState::KafkaOffset);
            checkpoint.identifier = ModelName::parse(&format!(
                "restore_checkpoint_source_{index:04}_bounded_cleanup"
            ))
            .assured("entity name is valid");
            store
                .stage_checkpoint(&authority, &checkpoint, 1, b"x")
                .assured("one bounded checkpoint stages");
        }
        let (allocations, result) = alloc_count::alloc_count!({
            store.publish_checkpoint_set(
                &domain,
                &authority,
                RestoreStateInventory {
                    checkpoints: 600,
                    payload_bytes: 600,
                },
            )
        });
        result.assured("the complete set publishes");
        eprintln!(
            "restore generation measurement: checkpoints=600 \
             publication_allocations={allocations:?}"
        );
        let held = store.db.snapshot();
        let mut next = authority.clone();
        next.generation += 1;
        let (allocations, result) = alloc_count::alloc_count!({
            store.publish_checkpoint_set(&domain, &next, RestoreStateInventory::default())
        });
        result.assured("empty replacement cleans every obsolete checkpoint in bounded batches");
        eprintln!(
            "restore generation measurement: checkpoints=600 cleanup_allocations={allocations:?}"
        );
        assert!(
            store
                .snapshot_backup_domain(
                    &domain,
                    &[
                        RuntimeStateKind::WasmProcessor,
                        RuntimeStateKind::KafkaOffset,
                        RuntimeStateKind::BranchLru,
                        RuntimeStateKind::MaterializedRelay
                    ]
                )
                .assured("selected empty set reads")
                .checkpoints
                .is_empty()
        );
        assert_eq!(
            held.prefix(
                &store.latest,
                StateNamespace::Restored(authority.generation).prefix(&domain)
            )
            .count(),
            600
        );
        assert_eq!(
            store
                .checkpoint_chunks
                .len()
                .assured("current chunks count reads"),
            0
        );
        assert_eq!(
            store
                .restore_staging
                .len()
                .assured("current receipts count reads"),
            0
        );
    }

    #[test]
    fn interrupted_cleanup_retains_future_staging_and_retries_the_published_generation() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let first = authority();
        for index in 0..600 {
            let mut checkpoint = placement("orders", RuntimeState::KafkaOffset);
            checkpoint.identifier = ModelName::parse(&format!(
                "restore_checkpoint_source_{index:04}_bounded_cleanup"
            ))
            .assured("the source name is valid");
            store
                .stage_checkpoint(&first, &checkpoint, 1, b"saved")
                .assured("each checkpoint stages");
        }
        store
            .publish_checkpoint_set(
                &domain,
                &first,
                RestoreStateInventory {
                    checkpoints: 600,
                    payload_bytes: 3000,
                },
            )
            .assured("the first complete generation publishes");
        let previous = store.db.snapshot();
        let previous_prefix = StateNamespace::Restored(first.generation).prefix(&domain);
        let second = RestoreStateAuthority {
            generation: first.generation + 1,
            ..first.clone()
        };
        let future = RestoreStateAuthority {
            generation: second.generation + 1,
            ..second.clone()
        };
        let checkpoint = placement("orders", RuntimeState::KafkaOffset);
        store
            .stage_checkpoint(&future, &checkpoint, 2, b"future")
            .assured("the future attempt stages before cleanup");
        let future_key = StateNamespace::Restored(future.generation)
            .key(&checkpoint)
            .assured("the placement encoding is bounded");
        let Err(error) = store.publish_restored_state(
            &domain,
            &second,
            RestoreStateInventory::default(),
            || {
                let remaining = store.latest.prefix(&previous_prefix).count();
                if remaining > 0 && remaining < 600 {
                    return Err(Report::new(RuntimePersistenceError::Cancelled));
                }
                Ok(())
            },
        ) else {
            panic!("cleanup stops after its first committed deletion batch");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::Cancelled
        ));
        let remaining = store.latest.prefix(&previous_prefix).count();
        assert!(
            remaining > 0 && remaining < 600,
            "cleanup committed one bounded batch"
        );
        assert_eq!(
            previous.prefix(&store.latest, &previous_prefix).count(),
            600
        );
        assert!(
            store
                .latest_snapshot(&checkpoint)
                .assured("the selected generation reads")
                .is_none()
        );
        assert!(
            store
                .restore_staging
                .contains_key(&future_key)
                .assured("future staging reads")
        );
        store
            .publish_checkpoint_set(&domain, &second, RestoreStateInventory::default())
            .assured("exact publication retry completes cleanup");
        assert_eq!(store.latest.prefix(&previous_prefix).count(), 0);
        assert!(
            store
                .restore_staging
                .contains_key(&future_key)
                .assured("future staging remains readable")
        );
        store
            .publish_checkpoint_set(
                &domain,
                &future,
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: 6,
                },
            )
            .assured("the preserved future attempt publishes its complete checkpoint");
        assert_eq!(
            store
                .latest_snapshot(&checkpoint)
                .assured("the checkpoint reads")
                .assured("the future checkpoint is selected")
                .payload,
            b"future"
        );
    }

    #[nervix_primitives::test]
    async fn a_guest_larger_than_the_quiesce_budget_stages_and_publishes_in_one_fixed_reservation()
    {
        use nervix_execution::{DataLimits, ExecutionConfig, OperationLimits};
        use ubyte::ByteUnit;

        let dir = tempfile::tempdir().assured("state directory opens");
        let defaults = ExecutionConfig::default();
        let executor = Executor::new(ExecutionConfig {
            data: DataLimits {
                data: ByteUnit::Mebibyte(16),
                quiesce_extra: ByteUnit::Mebibyte(16),
                ..defaults.data
            },
            limits: OperationLimits {
                relay_encoded_bytes: ByteUnit::Mebibyte(1),
                relay_decoded_bytes: ByteUnit::Mebibyte(1),
                relay_scratch_bytes: ByteUnit::Mebibyte(1),
                ..defaults.limits
            },
            ..defaults
        })
        .assured("the configured Data and extras admit their working sets");
        let store = Arc::new(open_store_with_executor(dir.path(), executor.clone()));
        assert_eq!(
            executor.budget_capacity(nervix_execution::DataKind::Quiesce),
            32 * 1024 * 1024
        );
        let length = 40 * 1024 * 1024_u64;
        let buffer = vec![7; RESTORE_STATE_CHUNK_BYTES];
        let mut hasher = blake3::Hasher::new();
        for _ in 0..length / u64::try_from(buffer.len()).verified("bounded buffer size fits") {
            hasher.update(&buffer);
        }
        let digest = *hasher.finalize().as_bytes();
        let guest = placement(
            "orders",
            RuntimeState::WasmProcessor {
                schema: SchemaFingerprint::from_digest([7; 32]),
                generation: WasmStateGeneration::FIRST,
            },
        );
        let domain = guest.domain.clone();
        let authority = authority();
        let work_store = store.clone();
        let measured_executor = executor.clone();
        let reservation = executor
            .reserve(
                nervix_execution::DataKind::Quiesce,
                RESTORE_STATE_WORKING_BYTES,
            )
            .await
            .assured("fixed work fits the default budget");
        executor
            .run_blocking(reservation, move |_charge, cancellation| {
                assert_eq!(
                    measured_executor.data_memory().total_bytes,
                    RESTORE_STATE_WORKING_BYTES
                );
                let began = nervix_primitives::time::Instant::now();
                let (allocations, result) = alloc_count::alloc_count!({
                    work_store.stage_restored_checkpoint(
                        &authority,
                        &guest,
                        CheckpointMetadata {
                            lineage: nervix_models::CheckpointLineage::new(0),
                            lsm: 10,
                            length,
                            digest,
                        },
                        std::io::repeat(7).take(length),
                        || {
                            cancellation
                                .check()
                                .change_context(RuntimePersistenceError::Cancelled)
                        },
                    )
                });
                result.assured("a large guest stages without a full-payload allocation");
                eprintln!(
                    "restore generation measurement: payload_bytes={length} staging_elapsed={:?} \
                     staging_allocations={allocations:?} \
                     reserved_bytes={RESTORE_STATE_WORKING_BYTES}",
                    began.elapsed()
                );
                let began = nervix_primitives::time::Instant::now();
                let (allocations, result) = alloc_count::alloc_count!({
                    work_store.publish_restored_state(
                        &domain,
                        &authority,
                        RestoreStateInventory {
                            checkpoints: 1,
                            payload_bytes: length,
                        },
                        || {
                            cancellation
                                .check()
                                .change_context(RuntimePersistenceError::Cancelled)
                        },
                    )
                });
                result.assured("the complete large generation publishes in the same reservation");
                eprintln!(
                    "restore generation measurement: payload_bytes={length} \
                     publication_elapsed={:?} publication_allocations={allocations:?} \
                     reserved_bytes={RESTORE_STATE_WORKING_BYTES}",
                    began.elapsed()
                );
            })
            .await
            .assured("the admitted storage job completes");
        assert_eq!(store.executor.data_memory().total_bytes, 0);
        assert_eq!(store.executor.snapshot().data.refused, 0);
    }

    #[test]
    fn a_missing_or_corrupt_required_format_marker_fails_to_open_the_current_store() {
        for damaged in [None, Some(b"invalid-format".as_slice())] {
            let dir = tempfile::tempdir().assured("state directory opens");
            let store = open_store(dir.path());
            let offsets = placement("orders", RuntimeState::KafkaOffset);
            store
                .persist_latest_snapshot(&offsets, 1, b"current")
                .assured("a current checkpoint persists");
            let format = store
                .db
                .keyspace("runtime_state_format", KeyspaceCreateOptions::default)
                .assured("the required format keyspace opens");
            match damaged {
                Some(value) => format
                    .insert(b"encoding", value)
                    .assured("the marker is corrupted"),
                None => format.remove(b"encoding").assured("the marker is missing"),
            }
            store
                .db
                .persist(PersistMode::SyncAll)
                .assured("the damaged current marker persists");
            drop(format);
            drop(store);
            let result = RuntimeStateStore::from_database(
                Database::builder(dir.path())
                    .open()
                    .assured("database opens"),
                Executor::default(),
                RestoreStagingMaxBytes::default_value(&()).as_u64(),
                nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
            );
            let Err(error) = result else {
                panic!("a damaged current format marker must fail to open");
            };
            assert!(matches!(
                error.current_context(),
                RuntimePersistenceError::InvalidStorageFormat
            ));
            assert!(
                error
                    .to_string()
                    .contains("recreate the node state directory")
            );
        }
    }

    #[test]
    fn malformed_current_namespace_keys_and_oversize_placements_fail_at_the_storage_boundary() {
        let offsets = placement("orders", RuntimeState::KafkaOffset);
        let key = StateNamespace::Restored(19)
            .key(&offsets)
            .assured("the placement encoding is bounded");
        for length in 0..generation::domain_prefix(&offsets.domain).len() + 10 {
            assert!(physical_namespace(&key[..length]).is_err());
        }
        let mut damaged = key.clone();
        damaged[generation::domain_prefix(&offsets.domain).len()] = b'?';
        let Err(error) = physical_namespace(&damaged) else {
            panic!("the namespace marker must be valid");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::InvalidStorageFormat
        ));
        let mut damaged = key;
        let index = generation::domain_prefix(&offsets.domain).len() + 10;
        damaged[index] = b'?';
        assert!(physical_placement(&damaged).is_err());
        let Err(error) = check_placement_bound(&vec![b'x'; 64 * 1024]) else {
            panic!("placement encoding must fit the bounded metadata reservation");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::CheckpointPlacementTooLarge
        ));
        let dir = tempfile::tempdir().assured("state directory opens");
        let store = open_store(dir.path());
        let mut oversized = offsets;
        oversized.branch_key = Some(
            BranchKey::from_fields([(
                nervix_models::FieldName::parse("tenant").assured("the field name is valid"),
                crate::runtime::RuntimeValue::String("x".repeat(64 * 1024)),
            )])
            .assured("the typed branch key is nonempty"),
        );
        let Err(error) = store.persist_latest_snapshot(&oversized, 1, b"checkpoint") else {
            panic!("the checkpoint writer enforces its physical placement bound");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::CheckpointPlacementTooLarge
        ));
    }
}
