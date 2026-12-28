//! Reclamation and accounting of unpublished generations and unreferenced active chunks.
//!
//! Layer: infrastructure.
//! - **Owns.** Bounded namespace deletion, current key/value accounting and checkpoint admission.
//! - **Depends on.** The installation barrier, one Fjall view and a caller's retained generations.
//! - **Must not know.** Consensus state, command retention policy or domain activation gates.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "restore accounting and reclamation run as admitted storage maintenance"
    )
)]

use std::collections::BTreeSet;

use nervix_models::LocalDatabaseOperation;

use super::{generation::*, *};
use crate::metrics::RestoreStagingObservation;

#[derive(Clone, Copy)]
enum MaintenanceKeyspace {
    Latest,
    Index,
    Chunks,
    Receipts,
}

impl MaintenanceKeyspace {
    const ALL: [Self; 4] = [Self::Latest, Self::Index, Self::Chunks, Self::Receipts];

    fn keyspace(self, store: &RuntimeStateStore) -> &Keyspace {
        match self {
            Self::Latest => &store.latest,
            Self::Index => &store.lsm_index,
            Self::Chunks => &store.checkpoint_chunks,
            Self::Receipts => &store.restore_staging,
        }
    }

    fn is_receipt(self) -> bool {
        matches!(self, Self::Receipts)
    }
}

/// The keys of the unpublished restore namespaces and the bytes of those keys and their values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct StagedUsage {
    pub(super) bytes: u64,
    pub(super) keys: u64,
}

impl StagedUsage {
    pub(super) fn with(self, added: Self) -> error_stack::Result<Self, RuntimePersistenceError> {
        let bytes = self
            .bytes
            .checked_add(added.bytes)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let keys = self
            .keys
            .checked_add(added.keys)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        Ok(Self { bytes, keys })
    }

    /// What is left of this usage once `part`, which it includes, is written.
    pub(super) fn without(self, part: Self) -> Self {
        let bytes = self
            .bytes
            .checked_sub(part.bytes)
            .assured("a usage includes the bytes of its parts");
        let keys = self
            .keys
            .checked_sub(part.keys)
            .assured("a usage includes the keys of its parts");
        Self { bytes, keys }
    }
}

/// The last measurement of unpublished restore staging, kept for as long as it is exact.
///
/// Measuring reads every staged entry, so it costs what the staging holds, and it runs under the
/// installation barrier that every checkpoint writer of the node takes. Everything that writes or
/// removes a key the measurement counts runs under that barrier too and forgets the measurement
/// first; an upload's write that completed then keeps it with what the write added. An admission
/// or a sweep that finds a measurement here therefore reads no staged entry, however much another
/// restore left unpublished.
#[derive(Default)]
pub(super) struct StagedUsageMeasurement {
    kept: ArcSwapOption<StagedUsage>,
}

impl StagedUsageMeasurement {
    fn kept(&self) -> Option<StagedUsage> {
        let kept = self.kept.load();
        kept.as_deref().copied()
    }

    /// Keep `usage` as what the unpublished namespaces hold now: a fresh measurement, or the one
    /// kept before a write with what that write added.
    fn keep(&self, usage: StagedUsage) {
        self.kept.store(Some(StdArc::new(usage)));
    }

    /// Drop the measurement because counted keys are about to be removed, to change what they
    /// count, or to be written. The next reader measures again unless the writer keeps the usage
    /// its completed write leaves.
    pub(super) fn forget(&self) {
        self.kept.store(None);
    }

    /// Run `write`, which adds `added` to the counted keys, and keep the measurement exact through
    /// it. A write that failed may have landed, so it leaves none.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted storage caller supplies one bounded write")
    )]
    pub(super) fn adding(
        &self,
        added: StagedUsage,
        write: impl FnOnce() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let before = self.kept();
        self.forget();
        write()?;
        if let Some(before) = before {
            self.keep(before.with(added)?);
        }
        Ok(())
    }
}

impl RuntimeStateStore {
    /// The unpublished key and value bytes, measured when no exact measurement is kept. The caller
    /// holds the installation barrier, so no counted key changes between a measurement and the
    /// moment it is kept.
    fn staged_usage(
        &self,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<StagedUsage, RuntimePersistenceError> {
        if let Some(kept) = self.restore_staging_usage.kept() {
            return Ok(kept);
        }
        let measured = self.measure_staged_usage(check)?;
        self.restore_staging_usage.keep(measured);
        Ok(measured)
    }

    /// Measure unpublished key and value sizes from one view, seeking past selected namespaces.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted storage caller checks cancellation between cursor entries"
        )
    )]
    fn measure_staged_usage(
        &self,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<StagedUsage, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let mut usage = StagedUsage::default();
        for kind in MaintenanceKeyspace::ALL {
            let keyspace = kind.keyspace(self);
            let mut cursor = Vec::new();
            while let Some((namespace, domain, next)) =
                next_namespace(&self.failures, &view, keyspace, &cursor)?
            {
                check()?;
                cursor = next;
                let active = self.active_namespace(&view, &domain)?;
                if namespace == StateNamespace::Initial
                    || (!kind.is_receipt() && namespace == active)
                {
                    continue;
                }
                for item in view.prefix(keyspace, namespace.prefix(&domain)) {
                    check()?;
                    // The cursor already holds the entry it stands on, so its value is not read
                    // from the keyspace a second time for its length.
                    let (key, value) = item
                        .into_inner()
                        .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                        .change_context(RuntimePersistenceError::ReadValue)?;
                    physical_namespace(&key)?;
                    let key_bytes = u64::try_from(key.len()).verified("database keys fit u64");
                    let value_bytes =
                        u64::try_from(value.len()).verified("database values fit u64");
                    let entry_bytes = key_bytes
                        .checked_add(value_bytes)
                        .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
                    usage = usage.with(StagedUsage {
                        bytes: entry_bytes,
                        keys: 1,
                    })?;
                }
            }
        }
        Ok(usage)
    }

    /// What the unpublished restore namespaces hold and what the shared keyspaces occupy on disk.
    /// The caller holds the installation barrier.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted storage caller checks cancellation between cursor entries"
        )
    )]
    pub(in crate::runtime) fn restore_staging_observation(
        &self,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<RestoreStagingObservation, RuntimePersistenceError> {
        let usage = self.staged_usage(check)?;
        let mut disk_bytes = self.restore_publications.disk_space();
        for kind in MaintenanceKeyspace::ALL {
            disk_bytes = disk_bytes
                .checked_add(kind.keyspace(self).disk_space())
                .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        }
        Ok(RestoreStagingObservation {
            staged_bytes: usage.bytes,
            staged_keys: usage.keys,
            limit_bytes: self.restore_staging_max_bytes,
            disk_bytes,
            ..RestoreStagingObservation::default()
        })
    }

    fn restore_key_domain(tail: &[u8]) -> error_stack::Result<DomainName, RuntimePersistenceError> {
        let Some(end) = tail.iter().position(|byte| *byte == 0) else {
            return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat));
        };
        let name = std::str::from_utf8(&tail[..end])
            .change_context(RuntimePersistenceError::InvalidStorageFormat)?;
        DomainName::decode(name).change_context(RuntimePersistenceError::InvalidStorageFormat)
    }

    /// The caller retains the applied consensus revision while this operation retains the
    /// installation barrier. The same lock order fences every queued installer and publisher.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the lifecycle caller supplies an immutable retention view \
                                   and cancellation; local callbacks remain analyzed")
    )]
    pub(in crate::runtime) fn reclaim_restore_staging(
        &self,
        retains: impl Fn(&DomainName, u64) -> bool,
        mut check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<RestoreStagingObservation, RuntimePersistenceError> {
        self.latest_snapshot_writer().with_installation(|| {
            check()?;
            // Nothing continues an upload into a generation that is about to be reclaimed.
            self.restored_uploads.end_unretained(&retains);
            let view = self.db.snapshot();
            let mut reclaimed = 0_u64;
            for kind in MaintenanceKeyspace::ALL {
                let keyspace = kind.keyspace(self);
                let mut cursor = Vec::new();
                while let Some((namespace, domain, next)) =
                    next_namespace(&self.failures, &view, keyspace, &cursor)?
                {
                    check()?;
                    cursor = next;
                    let active = self.active_namespace(&view, &domain)?;
                    if namespace == active
                        && let MaintenanceKeyspace::Chunks = kind
                    {
                        let bytes = self.reclaim_active_checkpoint_chunks(
                            &view, &domain, namespace, &mut check,
                        )?;
                        reclaimed = reclaimed
                            .checked_add(bytes)
                            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
                        continue;
                    }
                    let StateNamespace::Restored(generation) = namespace else {
                        continue;
                    };
                    let reclaim = if namespace == active {
                        kind.is_receipt()
                    } else {
                        !retains(&domain, generation)
                    };
                    if reclaim {
                        // These are keys the kept measurement counts, and a removal cut short
                        // has still removed some of them.
                        self.restore_staging_usage.forget();
                        let bytes = remove_bounded(
                            &self.failures,
                            &self.db,
                            keyspace,
                            &namespace.prefix(&domain),
                            |_| Ok(true),
                            &mut check,
                        )?;
                        reclaimed = reclaimed
                            .checked_add(bytes)
                            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
                    }
                }
            }
            // Release the iterator view before measuring the remaining live keys. Existing
            // readers retain their own complete snapshots through Fjall's retention mechanism.
            drop(view);
            let mut after = self.restore_staging_observation(&mut check)?;
            if reclaimed > 0 {
                self.db
                    .persist(PersistMode::SyncAll)
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Sync)
                    .change_context(RuntimePersistenceError::Synchronize)?;
            }
            // The chunk sets a newer checkpoint replaced were removed by its header switch; they
            // count as reclaimed together with what this sweep removed.
            after.reclaimed_bytes = reclaimed
                .checked_add(self.replaced_chunk_bytes.take())
                .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
            Ok(after)
        })
    }

    /// Reclaim the chunk sets at `addresses`, whose last holds were released, whose writes were cut
    /// short or whose headers a purge removed. A set that a header selects and a set held again
    /// stay. This reaches what an ended upload left in a generation its restore has not published,
    /// which a whole sweep keeps for as long as that restore applies. Returns the bytes removed.
    ///
    /// Each set takes the installation barrier for itself, so however many sets one purge left, a
    /// checkpoint writer waits for the removal of one of them.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted maintenance owner checks cancellation between \
                                   chunk sets and bounded deletion batches")
    )]
    pub(in crate::runtime) fn reclaim_released_copies(
        &self,
        addresses: &BTreeSet<Vec<u8>>,
        mut check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<u64, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let mut reclaimed = 0_u64;
        for address in addresses {
            check()?;
            let bytes =
                writer.with_installation(|| self.reclaim_released_copy(address, &mut check))?;
            reclaimed = reclaimed
                .checked_add(bytes)
                .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        }
        if reclaimed > 0 {
            self.db
                .persist(PersistMode::SyncAll)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Sync)
                .change_context(RuntimePersistenceError::Synchronize)?;
        }
        Ok(reclaimed)
    }

    /// Reclaim the chunk set at `address` where [`Self::reclaim_released_copies`] does, and return
    /// the bytes removed. Runs under the installation barrier.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted maintenance owner checks cancellation between \
                                   bounded deletion batches")
    )]
    fn reclaim_released_copy(
        &self,
        address: &[u8],
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<u64, RuntimePersistenceError> {
        if self.copy_holds.holds(address) {
            return Ok(0);
        }
        let view = self.db.snapshot();
        let Some(item) = view
            .range::<&[u8], _>(&self.checkpoint_chunks, address..)
            .next()
        else {
            return Ok(0);
        };
        let key = item
            .key()
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
            .change_context(RuntimePersistenceError::ReadValue)?;
        if !key.starts_with(address) {
            return Ok(0);
        }
        let chunks = CheckpointChunkSet::try_from(key.as_ref())?;
        if chunks.is_selected(&self.failures, &view, &self.latest)? {
            return Ok(0);
        }
        let (namespace, tail) = physical_namespace(address)?;
        let domain = Self::restore_key_domain(tail)?;
        if namespace != self.active_namespace(&view, &domain)? {
            // The kept measurement may count these keys.
            self.restore_staging_usage.forget();
        }
        remove_bounded(
            &self.failures,
            &self.db,
            &self.checkpoint_chunks,
            address,
            |_| Ok(true),
            check,
        )
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted maintenance owner checks cancellation between \
                                   segment sets and bounded deletion batches")
    )]
    fn reclaim_active_checkpoint_chunks(
        &self,
        view: &fjall::Snapshot,
        domain: &DomainName,
        namespace: StateNamespace,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<u64, RuntimePersistenceError> {
        let prefix = namespace.prefix(domain);
        let mut cursor = prefix.clone();
        let mut reclaimed = 0_u64;
        loop {
            check()?;
            let Some(item) = view
                .range::<&[u8], _>(&self.checkpoint_chunks, cursor.as_slice()..)
                .next()
            else {
                break;
            };
            let key = item
                .key()
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                .change_context(RuntimePersistenceError::ReadValue)?;
            if !key.starts_with(&prefix) {
                break;
            }
            let chunks = CheckpointChunkSet::try_from(key.as_ref())?;
            cursor = chunks.exclusive_end();
            // A receive, a preparation or an offered copy may hold chunks no header selects;
            // every hold is registered under the installation barrier this sweep holds.
            if chunks.is_selected(&self.failures, view, &self.latest)?
                || self.copy_holds.holds(&chunks.metadata_prefix())
            {
                continue;
            }
            let bytes = remove_bounded(
                &self.failures,
                &self.db,
                &self.checkpoint_chunks,
                &chunks.metadata_prefix(),
                |_| Ok(true),
                check,
            )?;
            reclaimed = reclaimed
                .checked_add(bytes)
                .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        }
        Ok(reclaimed)
    }

    /// Admit one checkpoint's complete footprint against the staging allowance, beside what the
    /// unpublished namespaces hold and what the uploads in progress still write there. Returns the
    /// keys and bytes this checkpoint writes, as a measurement counts them.
    pub(super) fn admit_restore_checkpoint(
        &self,
        placement_key: &[u8],
        metadata: CheckpointMetadata,
        header_bytes: usize,
        receipt_bytes: usize,
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<StagedUsage, RuntimePersistenceError> {
        let key_bytes = u64::try_from(placement_key.len()).verified("bounded keys fit u64");
        let chunk_key_bytes = key_bytes
            .checked_add(
                u64::try_from(CHUNK_COORDINATE_BYTES).verified("fixed chunk coordinates fit u64"),
            )
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let chunks = metadata.length.div_ceil(
            u64::try_from(RESTORE_STATE_CHUNK_BYTES).verified("the chunk policy fits u64"),
        );
        let chunk_keys = chunks
            .checked_mul(chunk_key_bytes)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        // One header, one receipt, and an index whose value is the placement key. The index key
        // adds a separator, the committed lineage and the local revision to that placement key.
        let metadata_keys = key_bytes
            .checked_mul(4)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let metadata_keys = metadata_keys
            .checked_add(
                u64::try_from(1 + 2 * std::mem::size_of::<u64>())
                    .verified("fixed index coordinates fit u64"),
            )
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let encoded_metadata = u64::try_from(header_bytes)
            .verified("bounded header fits u64")
            .checked_add(u64::try_from(receipt_bytes).verified("bounded receipt fits u64"))
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let requested = metadata
            .length
            .checked_add(chunk_keys)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let requested = requested
            .checked_add(metadata_keys)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let requested = requested
            .checked_add(encoded_metadata)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        // The chunks, and the header, index entry and receipt committed after them.
        let keys = chunks
            .checked_add(3)
            .ok_or(RuntimePersistenceError::RestoreStagingSize)?;
        let requested = StagedUsage {
            bytes: requested,
            keys,
        };
        let used = self
            .staged_usage(check)?
            .with(self.restored_uploads.unwritten()?)?;
        if used.with(requested)?.bytes > self.restore_staging_max_bytes {
            return Err(Report::new(RuntimePersistenceError::RestoreStagingQuota {
                limit: self.restore_staging_max_bytes,
                used: used.bytes,
                requested: requested.bytes,
            }));
        }
        Ok(requested)
    }
}

/// The required trailing zero separator gives every physical namespace a bounded exclusive end.
fn next_namespace(
    failures: &StoreFailures,
    view: &fjall::Snapshot,
    keyspace: &Keyspace,
    cursor: &[u8],
) -> error_stack::Result<Option<(StateNamespace, DomainName, Vec<u8>)>, RuntimePersistenceError> {
    let Some(item) = view
        .range::<&[u8], _>(
            keyspace,
            (
                std::ops::Bound::Included(cursor),
                std::ops::Bound::Unbounded,
            ),
        )
        .next()
    else {
        return Ok(None);
    };
    let key = item
        .key()
        .stop_on_failure(failures, LocalDatabaseOperation::Iterate)
        .change_context(RuntimePersistenceError::ReadValue)?;
    let (namespace, tail) = physical_namespace(&key)?;
    let domain = RuntimeStateStore::restore_key_domain(tail)?;
    let mut next = namespace.prefix(&domain);
    *next
        .last_mut()
        .verified("a constructed physical namespace ends with its required zero separator") = 1;
    Ok(Some((namespace, domain, next)))
}

#[cfg(test)]
#[path = "../../../tests/runtime/active_restore_chunks.rs"]
mod active_chunk_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "namespace_properties_tests.rs"]
mod namespace_properties;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "staged_usage_properties_tests.rs"]
mod staged_usage_properties;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(in crate::runtime::state_store) mod tests {
    use nervix_interconnect::backup::RestoreStateInventory;
    use nervix_models::SettingDefinition as _;

    use super::*;
    use crate::runtime::RestoreStagingMaxBytes;

    pub(in crate::runtime::state_store) fn store(
        path: &std::path::Path,
        limit: u64,
    ) -> RuntimeStateStore {
        RuntimeStateStore::from_database(
            Database::builder(path)
                .open()
                .assured("the test database opens"),
            Executor::default(),
            limit,
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("the current store opens")
    }

    pub(in crate::runtime::state_store) fn placement(domain: &str) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse(domain).assured("the test domain is valid"),
            kind: ModelKind::Ingestor,
            identifier: ModelName::parse("source").assured("the test name is valid"),
            state: RuntimeState::KafkaOffset,
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        }
    }

    pub(in crate::runtime::state_store) fn authority(
        generation: u64,
    ) -> nervix_models::RestoreStateAuthority {
        nervix_models::RestoreStateAuthority {
            leader: ClusterNodeName::parse("node-1").assured("the test node is valid"),
            term: 4,
            execution: nervix_models::CommandExecutionReference::parse("restore-attempt")
                .assured("the test execution is valid"),
            mutation_revision: 11,
            generation,
        }
    }

    pub(super) fn stage(
        store: &RuntimeStateStore,
        generation: u64,
        placement: &RuntimeStatePlacement,
        payload: &[u8],
    ) {
        store
            .stage_restored_checkpoint(
                &authority(generation),
                placement,
                CheckpointMetadata {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: 3,
                    length: u64::try_from(payload.len()).verified("test payload fits u64"),
                    digest: *blake3::hash(payload).as_bytes(),
                },
                payload,
                || Ok(()),
            )
            .assured("the checkpoint stages");
    }

    /// Replaces the state of `placement`'s domain with `payload`, the one checkpoint of the restore
    /// that publishes it.
    pub(in crate::runtime::state_store) fn publish_restored(
        store: &RuntimeStateStore,
        placement: &RuntimeStatePlacement,
        payload: &[u8],
    ) {
        let generation = 19;
        stage(store, generation, placement, payload);
        store
            .publish_restored_state(
                &placement.domain,
                &authority(generation),
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: u64::try_from(payload.len()).verified("test payload fits u64"),
                },
                || Ok(()),
            )
            .assured("the restored state is published");
    }

    pub(in crate::runtime::state_store) fn observe(
        store: &RuntimeStateStore,
    ) -> RestoreStagingObservation {
        store
            .restore_staging_observation(&mut || Ok(()))
            .assured("storage is measurable")
    }

    /// A staging quota refusal is a capacity outcome its caller keeps: no failure of the database
    /// is reported for it, and the database goes on serving.
    #[test]
    fn a_restore_staging_quota_refusal_reports_no_database_failure() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let recorded = crate::local_database::testing::RecordedFailures::new();
        let store = RuntimeStateStore::from_database(
            Database::builder(directory.path())
                .open()
                .assured("the test database opens"),
            Executor::default(),
            1,
            recorded.handle(nervix_models::LocalDatabase::Node),
        )
        .assured("the current store opens");
        let payload = b"more than the one byte the quota admits";
        let Err(error) = store.stage_restored_checkpoint(
            &authority(1),
            &placement("orders"),
            CheckpointMetadata {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 1,
                length: u64::try_from(payload.len()).verified("test payload fits u64"),
                digest: *blake3::hash(payload).as_bytes(),
            },
            &payload[..],
            || Ok(()),
        ) else {
            panic!("a checkpoint larger than the staging quota is refused");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::RestoreStagingQuota { .. }
        ));
        assert_eq!(recorded.failures(), []);
        assert!(
            store
                .latest_snapshot(&placement("orders"))
                .assured("the database still serves reads")
                .is_none()
        );
        assert_eq!(recorded.failures(), []);
    }

    #[test]
    fn quota_measures_all_checkpoint_keys_and_exact_retry_reuses_its_allowance() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let mut store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let checkpoint = placement("orders");
        let payload = vec![7; RESTORE_STATE_CHUNK_BYTES * 2 + 13];
        stage(&store, 19, &checkpoint, &payload);
        let usage = observe(&store);
        assert_eq!(
            usage.staged_keys, 6,
            "three chunks, header, index and receipt"
        );
        assert!(usage.staged_bytes > u64::try_from(payload.len()).verified("test payload fits"));
        store.restore_staging_max_bytes = usage.staged_bytes;
        stage(&store, 19, &checkpoint, &payload);
        assert_eq!(observe(&store).staged_bytes, usage.staged_bytes);
        let other = placement("another");
        let Err(error) = store.stage_restored_checkpoint(
            &authority(20),
            &other,
            CheckpointMetadata {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 1,
                length: 1,
                digest: *blake3::hash(b"x").as_bytes(),
            },
            &b"x"[..],
            || Ok(()),
        ) else {
            panic!("another checkpoint exceeds the exact allowance");
        };
        assert!(
            matches!(error.current_context(), RuntimePersistenceError::RestoreStagingQuota {
            limit, used, requested,
        } if *limit == usage.staged_bytes && *used == usage.staged_bytes && *requested > 1)
        );
        assert_eq!(observe(&store).staged_bytes, usage.staged_bytes);
        let reclaimed = store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("the abandoned checkpoint is reclaimed");
        assert_eq!(reclaimed.reclaimed_bytes, usage.staged_bytes);
        assert_eq!(reclaimed.staged_keys, 0);
        stage(&store, 20, &other, b"x");
    }

    #[test]
    fn partial_chunks_without_a_receipt_are_accounted_and_reclaimed_after_reopen() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let checkpoint = placement("orders");
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let payload = vec![9; RESTORE_STATE_CHUNK_BYTES * 2];
        let Err(error) = store.stage_restored_checkpoint(
            &authority(19),
            &checkpoint,
            CheckpointMetadata {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 3,
                length: u64::try_from(payload.len()).verified("test payload fits"),
                digest: *blake3::hash(&payload).as_bytes(),
            },
            &payload[..RESTORE_STATE_CHUNK_BYTES],
            || Ok(()),
        ) else {
            panic!("an upload that ends before its declared length is not complete");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::InvalidCheckpointChunks
        ));
        let usage = observe(&store);
        assert_eq!(usage.staged_keys, 1);
        assert!(
            usage.staged_bytes > u64::try_from(RESTORE_STATE_CHUNK_BYTES).verified("chunk fits")
        );
        assert_eq!(
            store.restore_staging.len().assured("receipt count reads"),
            0
        );
        store
            .db
            .persist(PersistMode::SyncAll)
            .assured("partial chunks are durable");
        drop(store);
        let reopened = self::store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        assert_eq!(observe(&reopened).staged_bytes, usage.staged_bytes);
        let swept = reopened
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("restart maintenance reclaims incomplete chunks");
        assert_eq!(swept.staged_bytes, 0);
        assert_eq!(swept.reclaimed_bytes, usage.staged_bytes);
    }

    #[test]
    fn reclamation_preserves_publication_live_generations_and_snapshot_readers() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let checkpoint = placement("orders");
        let initial = placement("another");
        store
            .persist_latest_snapshot(&initial, 1, b"initial")
            .assured("initial state persists");
        stage(&store, 19, &checkpoint, b"published");
        store
            .publish_restored_state(
                &checkpoint.domain,
                &authority(19),
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: 9,
                },
                || Ok(()),
            )
            .assured("the complete generation publishes");
        stage(&store, 20, &checkpoint, b"abandoned");
        stage(&store, 21, &checkpoint, b"applying");
        stage(&store, 22, &checkpoint, b"ahead");
        let reader = store.db.snapshot();
        let key = StateNamespace::Restored(20)
            .key(&checkpoint)
            .assured("placement fits");
        let header = reader
            .get(&store.latest, &key)
            .assured("snapshot reads")
            .assured("the abandoned generation was staged");
        let before = observe(&store);
        let retained = store
            .reclaim_restore_staging(
                |domain, generation| domain == &checkpoint.domain && generation >= 21,
                || Ok(()),
            )
            .assured("maintenance reclaims only the abandoned generation");
        assert!(retained.reclaimed_bytes > 0);
        assert!(retained.staged_bytes > 0 && retained.staged_bytes < before.staged_bytes);
        assert_eq!(
            read_checkpoint(
                &store.failures,
                &reader,
                &store.checkpoint_chunks,
                &key,
                &header
            )
            .assured("the retained snapshot reads its deleted chunks")
            .payload,
            b"abandoned"
        );
        store
            .publish_restored_state(
                &checkpoint.domain,
                &authority(21),
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: 8,
                },
                || Ok(()),
            )
            .assured("the active retained attempt still publishes");
        let completed = store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("the future attempt becomes abandoned");
        assert_eq!(completed.staged_bytes, 0);
        assert_eq!(
            store
                .latest_snapshot(&checkpoint)
                .assured("published state reads")
                .assured("published state exists")
                .payload,
            b"applying"
        );
        assert_eq!(
            store
                .latest_snapshot(&initial)
                .assured("initial state reads")
                .assured("initial state exists")
                .payload,
            b"initial"
        );
    }

    #[test]
    fn interrupted_bounded_reclamation_resumes_from_remaining_keys_after_restart() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let checkpoint = placement("orders");
        let key = StateNamespace::Restored(19)
            .key(&checkpoint)
            .assured("placement fits");
        let mut batch = store.db.batch();
        for offset in 0_u64..2400 {
            let mut chunk = chunk_prefix(
                &key,
                &CheckpointMetadata {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: 3,
                    length: 0,
                    digest: [0; 32],
                },
            );
            chunk.extend_from_slice(&offset.to_be_bytes());
            batch.insert(&store.checkpoint_chunks, chunk, b"payload");
        }
        batch
            .commit()
            .assured("incomplete checkpoint chunks persist");
        let snapshot = store.db.snapshot();
        let usage = observe(&store);
        let mut checks = 0;
        let Err(error) = store.reclaim_restore_staging(
            |_, _| false,
            || {
                checks += 1;
                if checks % 128 == 0 {
                    let remaining = store.checkpoint_chunks.len().assured("chunk count reads");
                    if remaining > 0 && remaining < 2400 {
                        return Err(Report::new(RuntimePersistenceError::Cancelled));
                    }
                }
                Ok(())
            },
        ) else {
            panic!("cancellation interrupts after a committed bounded batch");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::Cancelled
        ));
        let remaining = observe(&store);
        assert!(remaining.staged_keys > 0 && remaining.staged_keys < 2400);
        assert_eq!(snapshot.iter(&store.checkpoint_chunks).count(), 2400);
        drop(snapshot);
        store
            .db
            .persist(PersistMode::SyncAll)
            .assured("partial deletion persists");
        drop(store);
        let reopened = self::store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let completed = reopened
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("restart resumes bounded deletion");
        assert_eq!(completed.staged_bytes, 0);
        assert_eq!(completed.reclaimed_bytes, remaining.staged_bytes);
        assert!(completed.reclaimed_bytes < usage.staged_bytes);
    }

    #[test]
    fn cancelled_maintenance_and_unrepresentable_admission_preserve_the_store() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let checkpoint = placement("orders");
        stage(&store, 19, &checkpoint, b"retained");
        let before = observe(&store);
        let Err(error) = store.reclaim_restore_staging(
            |_, _| false,
            || Err(Report::new(RuntimePersistenceError::Cancelled)),
        ) else {
            panic!("a cancelled sweep mutates nothing");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::Cancelled
        ));
        assert_eq!(observe(&store).staged_bytes, before.staged_bytes);
        let key = StateNamespace::Restored(20)
            .key(&checkpoint)
            .assured("placement fits");
        let Err(error) = store.admit_restore_checkpoint(
            &key,
            CheckpointMetadata {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 1,
                length: u64::MAX,
                digest: [3; 32],
            },
            64,
            64,
            &mut || Ok(()),
        ) else {
            panic!("an unrepresentable storage charge fails");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::RestoreStagingSize
        ));
        assert_eq!(observe(&store).staged_bytes, before.staged_bytes);
    }

    #[cfg(feature = "deloxide")]
    pub(in crate::runtime::state_store) fn diagnostic_restore_reclamation() {
        quota_measures_all_checkpoint_keys_and_exact_retry_reuses_its_allowance();
        sweeps_and_staging_beside_a_retained_generation_read_none_of_its_entries_again();
        a_kept_measurement_stays_exact_through_retries_failures_publication_and_reclamation();
        partial_chunks_without_a_receipt_are_accounted_and_reclaimed_after_reopen();
        reclamation_preserves_publication_live_generations_and_snapshot_readers();
        interrupted_bounded_reclamation_resumes_from_remaining_keys_after_restart();
        cancelled_maintenance_and_unrepresentable_admission_preserve_the_store();
        maintenance_work_tracks_namespaces_in_a_published_store();
        super::active_chunk_tests::diagnostic_active_chunk_reclamation();
    }

    /// The usage the store answers admission and sweeps with is the one a fresh read of every
    /// staged entry gives.
    pub(in crate::runtime::state_store) fn assert_kept_measurement_is_exact(
        store: &RuntimeStateStore,
    ) {
        let answered = store
            .staged_usage(&mut || Ok(()))
            .assured("the store answers with its staging usage");
        let measured = store
            .measure_staged_usage(&mut || Ok(()))
            .assured("the staged entries are measurable");
        assert_eq!(answered, measured);
    }

    /// A restore that stopped after staging keeps its generation unpublished until its command
    /// ends. Once a node has measured it, the sweeps that follow and another restore staging
    /// beside it answer from that measurement: neither reads the retained entries again, under
    /// the barrier every checkpoint writer of the node waits for.
    #[test]
    fn sweeps_and_staging_beside_a_retained_generation_read_none_of_its_entries_again() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let retained = placement("retained");
        let retained_payload = vec![3; RESTORE_STATE_CHUNK_BYTES * 32];
        let staged = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        stage(&staged, 19, &retained, &retained_payload);
        drop(staged);
        // A node that starts knows nothing yet of what its database holds unpublished.
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let retained_keys = 32 + 3;

        let mut first_units = 0_u64;
        let first = store
            .reclaim_restore_staging(
                |_, _| true,
                || {
                    first_units += 1;
                    Ok(())
                },
            )
            .assured("the first sweep measures the retained generation");
        assert_eq!(first.staged_keys, retained_keys);
        assert!(
            first_units >= retained_keys,
            "the first sweep after a start reads every retained entry once"
        );

        let mut idle_units = 0_u64;
        let idle = store
            .reclaim_restore_staging(
                |_, _| true,
                || {
                    idle_units += 1;
                    Ok(())
                },
            )
            .assured("an idle sweep completes");
        assert_eq!(idle.staged_bytes, first.staged_bytes);
        assert_eq!(idle.staged_keys, retained_keys);
        assert!(
            idle_units < 16,
            "an idle sweep visits namespaces, and read {idle_units} units of a retained generation"
        );

        let beside = placement("beside");
        let payload = vec![5; RESTORE_STATE_CHUNK_BYTES * 2 + 1];
        let mut staging_units = 0_u64;
        store
            .stage_restored_checkpoint(
                &authority(20),
                &beside,
                CheckpointMetadata {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: 3,
                    length: u64::try_from(payload.len()).verified("test payload fits u64"),
                    digest: *blake3::hash(&payload).as_bytes(),
                },
                payload.as_slice(),
                || {
                    staging_units += 1;
                    Ok(())
                },
            )
            .assured("another restore stages beside the retained generation");
        assert!(
            staging_units < 16,
            "staging three chunks read {staging_units} units of a retained generation"
        );
        assert_eq!(
            observe(&store).staged_keys,
            retained_keys + 6,
            "three chunks, header, index and receipt joined the retained generation"
        );
        assert_kept_measurement_is_exact(&store);
    }

    /// The measurement a store keeps stays the one a fresh read gives through a retry that removes
    /// its own earlier attempt, a stream that fails its digest and leaves chunks without a receipt,
    /// the retry that replaces those chunks, a publication, and a sweep that reclaims what was
    /// never published.
    #[test]
    fn a_kept_measurement_stays_exact_through_retries_failures_publication_and_reclamation() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let orders = placement("orders");
        let payload = vec![7; RESTORE_STATE_CHUNK_BYTES + 5];
        stage(&store, 19, &orders, &payload);
        assert_eq!(observe(&store).staged_keys, 5);
        assert_kept_measurement_is_exact(&store);

        let retried = &payload[..9];
        stage(&store, 19, &orders, retried);
        assert_eq!(
            observe(&store).staged_keys,
            4,
            "a retry removes its earlier attempt before it stages one chunk"
        );
        assert_kept_measurement_is_exact(&store);

        let invoices = placement("invoices");
        let Err(error) = store.stage_restored_checkpoint(
            &authority(19),
            &invoices,
            CheckpointMetadata {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 3,
                length: u64::try_from(payload.len()).verified("test payload fits u64"),
                digest: [9; 32],
            },
            payload.as_slice(),
            || Ok(()),
        ) else {
            panic!("a stream that differs from its declared digest does not stage");
        };
        assert!(matches!(
            error.current_context(),
            RuntimePersistenceError::InvalidCheckpointChunks
        ));
        assert_eq!(
            observe(&store).staged_keys,
            6,
            "the refused stream left its two chunks without a receipt"
        );
        assert_kept_measurement_is_exact(&store);

        stage(&store, 19, &invoices, &payload);
        assert_eq!(
            observe(&store).staged_keys,
            9,
            "the retry replaced the two orphaned chunks with a complete checkpoint"
        );
        assert_kept_measurement_is_exact(&store);

        store
            .publish_restored_state(
                &orders.domain,
                &authority(19),
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: u64::try_from(retried.len()).verified("test payload fits u64"),
                },
                || Ok(()),
            )
            .assured("the complete generation publishes");
        assert_eq!(
            observe(&store).staged_keys,
            5,
            "a published generation and its receipt leave unpublished staging"
        );
        assert_kept_measurement_is_exact(&store);

        let swept = store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("a sweep reclaims what no restore retains");
        assert_eq!(swept.staged_keys, 0);
        assert_kept_measurement_is_exact(&store);
    }

    #[test]
    fn malformed_namespace_names_fail_accounting_with_their_typed_cause() {
        for byte in [b'!', 0xff, b'O'] {
            let directory = tempfile::tempdir().assured("the test directory opens");
            let store = store(
                directory.path(),
                RestoreStagingMaxBytes::default_value(&()).as_u64(),
            );
            let mut key = StateNamespace::Restored(19)
                .key(&placement("orders"))
                .assured("the current placement encodes");
            let tail_offset = key.len()
                - physical_namespace(&key)
                    .assured("the current namespace decodes")
                    .1
                    .len();
            key[0] = byte;
            key[tail_offset] = byte;
            store
                .checkpoint_chunks
                .insert(key, b"payload")
                .assured("the fixture corrupts the required namespace name");
            let Err(error) = store.reclaim_restore_staging(|_, _| false, || Ok(())) else {
                panic!("accounting must validate the required namespace name");
            };
            assert!(matches!(
                error.current_context(),
                RuntimePersistenceError::InvalidStorageFormat
            ));
            if byte == 0xff {
                assert!(error.contains::<std::str::Utf8Error>());
            } else {
                assert!(error.contains::<nervix_models::NameError>());
            }
            assert_eq!(
                store.checkpoint_chunks.len().assured("chunk count reads"),
                1,
                "a failed validation preserves the stored data for diagnosis"
            );
        }
    }

    #[test]
    fn maintenance_work_tracks_namespaces_in_a_published_store() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let checkpoint = placement("orders");
        let payload = vec![7; RESTORE_STATE_CHUNK_BYTES * 256];
        stage(&store, 19, &checkpoint, &payload);
        store
            .publish_restored_state(
                &checkpoint.domain,
                &authority(19),
                RestoreStateInventory {
                    checkpoints: 1,
                    payload_bytes: u64::try_from(payload.len()).verified("test payload fits"),
                },
                || Ok(()),
            )
            .assured("the large complete generation publishes");
        let mut units = 0;
        let swept = store
            .reclaim_restore_staging(
                |_, _| false,
                || {
                    units += 1;
                    Ok(())
                },
            )
            .assured("idle maintenance seeks across the selected namespaces");
        assert!(
            units < 64,
            "maintenance visits namespaces while 256 published chunks stay selected"
        );
        assert_eq!(swept.staged_bytes, 0);
        assert_eq!(
            store
                .latest_snapshot(&checkpoint)
                .assured("published state reads")
                .assured("published state exists")
                .payload,
            payload
        );
    }
}
