//! Checkpoint copies kept in pieces while they move between nodes.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Holding a copy's chunk set against reclamation, receiving a copy one chunk at a time
//!   and selecting it only once its length and digest match, writing a copy a node offers another
//!   node or keeps for a preparation, taking a save this node encodes straight into chunks, and
//!   selecting a held copy as a placement's checkpoint.
//! - **Depends on.** The state store's namespace fence, installation barrier, chunk encoding and
//!   durability barrier.
//! - **Must not know.** Interconnect streams, archive layouts or runtime activation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroUsize;

use nervix_execution::Cancellation;
use nervix_models::LocalDatabaseOperation;
use nervix_primitives::collections::{DashMap, dash_map::Entry};

use super::{generation::*, *};

/// The chunk sets something other than a selected header still needs: a receive in progress, a
/// prepared handoff or forced recovery, or a copy offered to another node, each counted by the
/// chunk prefix it is stored under. A hold is registered under the installation barrier, which
/// every sweep and every replaced header holds while it removes a chunk set, so neither removes a
/// set that a registration it raced with is about to write. Releasing a hold needs only this map:
/// it lets a later removal take the set.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a receive, a preparation, an offered copy or a projected slice registers and \
                  releases one chunk set's hold, and a header switch or a sweep reads it before \
                  it removes that set",
        key = "one chunk set's prefix",
        bound = "one shard guard for one count change or read; no guard across await or a storage \
                 call; entries bounded by the copies held at once"
    )
)]
pub(in crate::runtime) struct CopyHolds {
    held: DashMap<Vec<u8>, NonZeroUsize>,
    /// Told of every chunk set whose last hold is released, which is reclaimable unless a header
    /// selects it.
    released: Arc<super::staging_signals::RestoreStagingSignals>,
}

impl CopyHolds {
    pub(super) fn new(released: Arc<super::staging_signals::RestoreStagingSignals>) -> Self {
        Self {
            held: DashMap::default(),
            released,
        }
    }

    pub(super) fn holds(&self, address: &[u8]) -> bool {
        self.held.contains_key(address)
    }

    pub(super) fn add(&self, address: Vec<u8>) {
        match self.held.entry(address) {
            Entry::Occupied(mut held) => {
                let count = held.get().checked_add(1).assured("holds fit usize");
                held.insert(count);
            }
            Entry::Vacant(free) => {
                free.insert(NonZeroUsize::MIN);
            }
        }
    }

    pub(super) fn release(&self, address: &[u8]) {
        let Entry::Occupied(mut held) = self.held.entry(address.to_vec()) else {
            return;
        };
        let remaining = held
            .get()
            .get()
            .checked_sub(1)
            .assured("a registered hold counts at least one");
        match NonZeroUsize::new(remaining) {
            Some(fewer) => {
                held.insert(fewer);
            }
            None => {
                held.remove();
                self.released.copy_released(address.to_vec());
            }
        }
    }
}

/// The key and value bytes of the chunk sets removed because a newer checkpoint replaced the
/// header that selected them, since the last completed maintenance sweep reported them. A sweep
/// reports them with the bytes it reclaimed itself, so replaced chunks count as reclaimed whether
/// their header switch or a sweep removed them.
#[derive(Debug, Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a header switch counts the replaced chunk set it removes, and a completed \
                  maintenance sweep reports and clears the count",
        key = "the store's replaced chunk bytes",
        bound = "one read-modify-write per removal or sweep; no guard"
    )
)]
pub(in crate::runtime) struct ReplacedChunkBytes {
    pending: AtomicU64,
}

impl ReplacedChunkBytes {
    pub(super) fn add(&self, bytes: u64) {
        self.pending.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(super) fn take(&self) -> u64 {
        self.pending.swap(0, Ordering::Relaxed)
    }
}

/// One hold on a chunk set, released when the last clone of its copy is dropped. A write of its
/// chunks keeps a clone until it landed: a caller that leaves takes back only a write that waits
/// for a storage thread, and one that already runs would otherwise land after the set was
/// reclaimed.
#[derive(Debug)]
struct CopyHold {
    holds: Arc<CopyHolds>,
    address: Vec<u8>,
}

impl Drop for CopyHold {
    fn drop(&mut self) {
        self.holds.release(&self.address);
    }
}

/// A checkpoint copy this node's store keeps in pieces in one namespace of a placement's domain,
/// and the hold that keeps its chunks from being reclaimed. Clones share the one hold.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct HeldCopy {
    metadata: CheckpointMetadata,
    namespace: StateNamespace,
    hold: Arc<CopyHold>,
}

impl PartialEq for HeldCopy {
    fn eq(&self, other: &Self) -> bool {
        self.metadata == other.metadata && self.namespace == other.namespace
    }
}

impl HeldCopy {
    pub(in crate::runtime) fn metadata(&self) -> CheckpointMetadata {
        self.metadata
    }

    pub(in crate::runtime) fn lsm(&self) -> u64 {
        self.metadata.lsm
    }

    pub(in crate::runtime) fn length(&self) -> u64 {
        self.metadata.length
    }

    pub(super) fn namespace(&self) -> StateNamespace {
        self.namespace
    }

    /// The prefix its chunks are written under.
    pub(super) fn chunk_prefix(&self) -> &[u8] {
        &self.hold.address
    }
}

/// Write `payload` as the chunks that follow `prefix`, one bounded write each, with `check` before
/// each one. Nothing selects them until a header names them, and every write lands in the
/// database's one journal before that header, so a header that survives a crash finds its chunks.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the admitted storage caller supplies the check of one bounded chunk write; \
                  local callbacks remain analyzed"
    )
)]
pub(super) fn write_chunks(
    failures: &StoreFailures,
    chunks: &Keyspace,
    prefix: &[u8],
    payload: &[u8],
    check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
) -> error_stack::Result<(), RuntimePersistenceError> {
    let mut offset = 0_u64;
    for chunk in payload.chunks(RESTORE_STATE_CHUNK_BYTES) {
        check()?;
        write_chunk(failures, chunks, prefix, offset, chunk)?;
        offset = offset
            .checked_add(u64::try_from(chunk.len()).verified("one chunk fits u64"))
            .ok_or(RuntimePersistenceError::InvalidCheckpointChunks)?;
    }
    Ok(())
}

/// Copy the chunk set `metadata` names from under the placement key `from` to under `to`, one
/// chunk at a time, reading through `view`.
pub(super) fn copy_chunks(
    failures: &StoreFailures,
    view: &fjall::Snapshot,
    chunks: &Keyspace,
    from: &[u8],
    to: &[u8],
    metadata: &CheckpointMetadata,
) -> error_stack::Result<(), RuntimePersistenceError> {
    let source = chunk_prefix(from, metadata);
    let target = chunk_prefix(to, metadata);
    for item in view.prefix(chunks, &source) {
        let (key, bytes) = item
            .into_inner()
            .stop_on_failure(failures, LocalDatabaseOperation::Iterate)
            .change_context(RuntimePersistenceError::ReadValue)?;
        let Some(offset) = key.strip_prefix(source.as_slice()) else {
            return Err(Report::new(
                RuntimePersistenceError::InvalidCheckpointChunks,
            ));
        };
        let mut copied = target.clone();
        copied.extend_from_slice(offset);
        chunks
            .insert(copied, bytes)
            .stop_on_failure(failures, LocalDatabaseOperation::Write)
            .change_context(RuntimePersistenceError::WriteValue)?;
    }
    Ok(())
}

/// Write `chunk` as the bytes from `offset` on of the chunk set under `prefix`.
pub(super) fn write_chunk(
    failures: &StoreFailures,
    chunks: &Keyspace,
    prefix: &[u8],
    offset: u64,
    chunk: &[u8],
) -> error_stack::Result<(), RuntimePersistenceError> {
    let mut key = prefix.to_vec();
    key.extend_from_slice(&offset.to_be_bytes());
    chunks
        .insert(key, chunk)
        .stop_on_failure(failures, LocalDatabaseOperation::Write)
        .change_context(RuntimePersistenceError::WriteValue)
}

impl LatestSnapshotWriter {
    /// Hold the chunk set `metadata` names for `placement` in the namespace its domain selects
    /// now, and return it with the chunk prefix it is written under. Runs on a storage worker,
    /// under the installation barrier.
    fn hold_copy(
        &self,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<(HeldCopy, Vec<u8>), RuntimePersistenceError> {
        self.with_installation(|| {
            let namespace = self.active_namespace(&self.db.snapshot(), &placement.domain)?;
            let held = self.hold_in(namespace, placement, metadata)?;
            let prefix = held.hold.address.clone();
            Ok((held, prefix))
        })
    }

    /// Hold the chunk set of the save `metadata` describes for `placement` in `namespace`, the one
    /// its domain selected when the save began, and return it with the chunk prefix it is written
    /// under. `None` when there is nothing to save any more: a restore replaced that namespace
    /// since, or the placement keeps what it selects, as `when` decides. Runs on a storage worker,
    /// under the installation barrier.
    fn hold_save(
        &self,
        namespace: StateNamespace,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        when: CopySelection,
    ) -> error_stack::Result<Option<(HeldCopy, Vec<u8>)>, RuntimePersistenceError> {
        self.with_installation(|| {
            let view = self.db.snapshot();
            if self.active_namespace(&view, &placement.domain)? != namespace {
                return Ok(None);
            }
            let current = self.selected(&view, &namespace.key(placement)?)?;
            if when.keeps(&current, &metadata) {
                return Ok(None);
            }
            let held = self.hold_in(namespace, placement, metadata)?;
            let prefix = held.hold.address.clone();
            Ok(Some((held, prefix)))
        })
    }

    /// Hold the chunk set the header of `placement` selects when it is `metadata`, stored in
    /// pieces, without copying it. `None` when the placement selects anything else.
    fn hold_selected(
        &self,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<Option<HeldCopy>, RuntimePersistenceError> {
        self.with_installation(|| {
            let view = self.db.snapshot();
            let namespace = self.active_namespace(&view, &placement.domain)?;
            let selected = self.selected(&view, &namespace.key(placement)?)?;
            if selected.chunks != Some(metadata) {
                return Ok(None);
            }
            self.hold_in(namespace, placement, metadata).map(Some)
        })
    }

    /// Keep the copy the header of `placement` selects readable when it is `metadata`, whatever is
    /// selected after it: a copy stored in pieces is held where it is, and one stored whole, which
    /// the next header replaces, is written as the one chunk of a held copy. `None` when the
    /// placement selects anything else.
    fn keep_selected_now(
        &self,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<Option<HeldCopy>, RuntimePersistenceError> {
        self.with_installation(|| {
            let view = self.db.snapshot();
            let namespace = self.active_namespace(&view, &placement.domain)?;
            let raw = view
                .get(&self.latest, namespace.key(placement)?)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                .change_context(RuntimePersistenceError::ReadValue)?;
            let Some(raw) = raw else {
                return Ok(None);
            };
            match StoredCheckpoint::decode(&raw)? {
                StoredCheckpoint::Segmented(selected) if selected == metadata => {
                    self.hold_in(namespace, placement, metadata).map(Some)
                }
                StoredCheckpoint::Inline(entry) if CheckpointMetadata::of(&entry) == metadata => {
                    let held = self.hold_in(namespace, placement, metadata)?;
                    write_chunks(
                        &self.failures,
                        &self.checkpoint_chunks,
                        &held.hold.address,
                        &entry.payload,
                        &mut || Ok(()),
                    )?;
                    Ok(Some(held))
                }
                StoredCheckpoint::Segmented(_) | StoredCheckpoint::Inline(_) => Ok(None),
            }
        })
    }

    /// Hold the chunk set `metadata` names for `placement` in `namespace`. Runs under the
    /// installation barrier.
    pub(super) fn hold_in(
        &self,
        namespace: StateNamespace,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<HeldCopy, RuntimePersistenceError> {
        let prefix = chunk_prefix(&namespace.key(placement)?, &metadata);
        self.copy_holds.add(prefix.clone());
        Ok(HeldCopy {
            metadata,
            namespace,
            hold: Arc::new(CopyHold {
                holds: self.copy_holds.clone(),
                address: prefix,
            }),
        })
    }

    /// Select `copy` as the checkpoint of `placement` unless `when` lets it keep the one it
    /// selects. Returns whether it selected the copy. A restore that replaced the copy's namespace
    /// since refuses [`CopySelection::Replace`] and makes any other selection inert.
    ///
    /// The placement selects the copy's chunks, or stores it whole from `whole`, all of its bytes,
    /// when it fits one chunk and was never written.
    fn select_held_copy_now(
        &self,
        placement: &RuntimeStatePlacement,
        copy: &HeldCopy,
        whole: Option<Vec<u8>>,
        when: CopySelection,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        self.with_installation(|| {
            let view = self.db.snapshot();
            if self.active_namespace(&view, &placement.domain)? != copy.namespace {
                return match when {
                    CopySelection::Replace => {
                        Err(Report::new(RuntimePersistenceError::StalePreparedCopies))
                    }
                    CopySelection::Newer | CopySelection::NotOlder => Ok(false),
                };
            }
            let key = copy.namespace.key(placement)?;
            let current = self.selected(&view, &key)?;
            if when.keeps(&current, &copy.metadata) {
                return Ok(false);
            }
            match whole {
                Some(payload) => self.select_payload(
                    &key,
                    current,
                    PersistedRuntimeStateEntry {
                        lineage: copy.metadata.lineage,
                        lsm: copy.metadata.lsm,
                        payload,
                    },
                )?,
                None => self.select_header(
                    &key,
                    current,
                    copy.metadata.revision(),
                    StoredCheckpoint::Segmented(copy.metadata).encode()?,
                    Some(copy.metadata),
                )?,
            }
            Ok(true)
        })
    }
}

/// When a written copy is selected as its placement's checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum CopySelection {
    /// Only in place of an older revision, or of none.
    Newer,
    /// In place of the same revision too. A revision counts what changed in a state, and two copies
    /// at the same one can still be different bytes: a relay's names the assignment it was captured
    /// under, and its next owner refuses the copy of an earlier one.
    NotOlder,
    /// In place of whatever the placement selected, as a key that moved into it is: a revision the
    /// placement kept from an earlier lifetime of the key is not newer than it.
    Replace,
}

impl CopySelection {
    /// Whether a placement that selects `current` keeps it, so that the copy `offered` describes
    /// need not be written or selected.
    pub(super) fn keeps(self, current: &SelectedCheckpoint, offered: &CheckpointMetadata) -> bool {
        let Some(revision) = current.revision else {
            return false;
        };
        match self {
            Self::Newer => revision >= offered.revision(),
            Self::NotOlder => revision > offered.revision() || current.chunks == Some(*offered),
            Self::Replace => false,
        }
    }
}

impl RuntimeStateStore {
    /// Hold the chunk set the header of `placement` selects when it is `metadata`, stored in
    /// pieces, without copying it. `None` when the placement selects anything else.
    pub(in crate::runtime) fn hold_selected(
        &self,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<Option<HeldCopy>, RuntimePersistenceError> {
        self.latest_snapshot_writer()
            .hold_selected(placement, metadata)
    }

    /// Keep the copy `placement` selects when it is `metadata`, so a node that was told of it can
    /// still read it once a newer copy is selected. It stays readable until the last clone of the
    /// returned copy is dropped. `None` when the placement selects anything else.
    pub(in crate::runtime) async fn keep_selected(
        &self,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<Option<HeldCopy>, RuntimePersistenceError> {
        // Only a copy stored whole is opened, and it fits one chunk.
        let one_chunk =
            u64::try_from(RESTORE_STATE_CHUNK_BYTES).verified("the chunk policy fits u64");
        let opened = metadata.length.min(one_chunk);
        let charge = self
            .executor
            .reserve(
                nervix_execution::DataKind::Quiesce,
                Self::bounded_snapshot_working_bytes(opened)?,
            )
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let writer = self.latest_snapshot_writer();
        let placement = placement.clone();
        self.executor
            .run_blocking(charge, move |_charge, _cancellation| {
                writer.keep_selected_now(&placement, metadata)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }

    /// Begin receiving the copy of `placement` that `metadata` describes. The copy's chunks are
    /// held from now until the returned receiver, or what it becomes, is dropped.
    #[cfg(test)]
    pub(in crate::runtime) async fn receive_copy(
        store: &Arc<Self>,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<CopyReceiver, RuntimePersistenceError> {
        // One chunk is all a receive holds of a copy in memory.
        let charge = store
            .executor
            .reserve(
                nervix_execution::DataKind::Transfer,
                CopyReceiver::chunk_charge(&metadata),
            )
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        Self::receive_copy_within(store, placement, metadata, charge).await
    }

    /// Begin the receive under `charge`, which its caller took for the receiver's chunk,
    /// [`CopyReceiver::chunk_charge`] bytes, together with whatever else its operation holds.
    ///
    /// Non-security BLAKE3: checks the received copy against the description its owner sent over
    /// the authenticated interconnect; peer and placement admission are separate.
    pub(in crate::runtime) async fn receive_copy_within(
        store: &Arc<Self>,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        charge: Reservation,
    ) -> error_stack::Result<CopyReceiver, RuntimePersistenceError> {
        let writer = store.latest_snapshot_writer();
        let owned = placement.clone();
        let (held, prefix) = store
            .executor
            .run_blocking(
                store
                    .executor
                    .charge_nothing(nervix_execution::DataKind::Quiesce),
                move |_charge, _cancellation| writer.hold_copy(&owned, metadata),
            )
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        Ok(CopyReceiver::writing(
            store, placement, held, prefix, charge,
        ))
    }

    /// Begin taking the save of `placement` that `metadata` describes, which this node encodes
    /// straight into the chunks the returned receiver writes. `namespace` is what
    /// [`Self::selected_namespace`] answered as the save began, and `charge` covers the receiver's
    /// chunk, [`CopyReceiver::chunk_charge`] bytes.
    ///
    /// `None` when there is nothing to save any more: a restore replaced the namespace since, or
    /// the placement keeps what it selects, as `when` decides.
    pub(super) async fn receive_save(
        store: &Arc<Self>,
        namespace: StateNamespace,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        when: CopySelection,
        charge: Reservation,
    ) -> error_stack::Result<Option<CopyReceiver>, RuntimePersistenceError> {
        let writer = store.latest_snapshot_writer();
        let owned = placement.clone();
        let held = store
            .executor
            .run_blocking(
                store
                    .executor
                    .charge_nothing(nervix_execution::DataKind::Quiesce),
                move |_charge, _cancellation| writer.hold_save(namespace, &owned, metadata, when),
            )
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        let Some((held, prefix)) = held else {
            return Ok(None);
        };
        Ok(Some(CopyReceiver::writing(
            store, placement, held, prefix, charge,
        )))
    }

    /// The namespace `domain` selects now. A save reads it as it begins, so a restore that replaces
    /// the domain's state while the save is encoded makes the save inert.
    pub(super) async fn selected_namespace(
        &self,
        domain: &DomainName,
    ) -> error_stack::Result<StateNamespace, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let domain = domain.clone();
        self.executor
            .run_blocking(
                self.executor
                    .charge_nothing(nervix_execution::DataKind::Quiesce),
                move |_charge, _cancellation| {
                    writer.active_namespace(&writer.namespace_view, &domain)
                },
            )
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }

    /// Write `entry`, a copy of `placement` this node offers another node or keeps for a
    /// preparation, in chunks it holds until the returned copy's last clone is dropped, and return
    /// once it is on stable storage. The caller's charge covers `entry` until it is written.
    pub(in crate::runtime) async fn write_held_copy(
        &self,
        placement: &RuntimeStatePlacement,
        entry: PersistedRuntimeStateEntry,
        charge: Reservation,
    ) -> error_stack::Result<HeldCopy, RuntimePersistenceError> {
        let metadata = CheckpointMetadata::of(&entry);
        let writer = self.latest_snapshot_writer();
        let owned = placement.clone();
        let held = self
            .executor
            .run_blocking(charge, move |_charge, _cancellation| {
                let (held, prefix) = writer.hold_copy(&owned, metadata)?;
                write_chunks(
                    &writer.failures,
                    &writer.checkpoint_chunks,
                    &prefix,
                    &entry.payload,
                    &mut || Ok(()),
                )?;
                Ok::<_, Report<RuntimePersistenceError>>(held)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        self.synchronize().await?;
        Ok(held)
    }

    /// [`Self::write_held_copy`] on the calling thread, for owner tests that build preparations.
    #[cfg(test)]
    pub(in crate::runtime) fn held_copy_of(
        &self,
        placement: &RuntimeStatePlacement,
        entry: &PersistedRuntimeStateEntry,
    ) -> error_stack::Result<HeldCopy, RuntimePersistenceError> {
        let metadata = CheckpointMetadata::of(entry);
        let writer = self.latest_snapshot_writer();
        let (held, prefix) = writer.hold_copy(placement, metadata)?;
        write_chunks(
            &self.failures,
            &self.checkpoint_chunks,
            &prefix,
            &entry.payload,
            &mut || Ok(()),
        )?;
        Ok(held)
    }

    /// The chunks the store keeps once a sweep reclaimed every set that no header selects and
    /// nothing holds, for tests of what a held copy costs.
    #[cfg(test)]
    pub(in crate::runtime) fn chunks_after_a_sweep(&self) -> usize {
        self.reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("a sweep reads and removes chunks of the test's own store");
        self.checkpoint_chunks
            .len()
            .assured("the test's own store counts its chunks")
    }

    /// A reader of `copy`, a copy of `placement` this store holds, one chunk at a time from one
    /// database view, checking its length and digest as it reads.
    pub(in crate::runtime) fn held_copy_reader(
        &self,
        placement: &RuntimeStatePlacement,
        copy: &HeldCopy,
    ) -> error_stack::Result<checkpoint_reader::CheckpointReader, RuntimePersistenceError> {
        let key = copy.namespace.key(placement)?;
        Ok(checkpoint_reader::CheckpointReader::of_chunks(
            self.db.snapshot(),
            self.checkpoint_chunks.clone(),
            &key,
            copy.metadata,
            self.failures.clone(),
        ))
    }

    /// Read all of `copy`, a copy of `placement` this store holds, on a storage worker into one
    /// buffer that `charge`, which covers the copy's exact length, keeps charged.
    pub(in crate::runtime) async fn read_held_copy(
        &self,
        placement: &RuntimeStatePlacement,
        copy: &HeldCopy,
        charge: Reservation,
    ) -> error_stack::Result<(PersistedRuntimeStateEntry, Reservation), RuntimePersistenceError>
    {
        let reader = self.held_copy_reader(placement, copy)?;
        self.read_whole(reader, copy.metadata(), charge).await
    }

    /// Read all of `selected` through the database view that selected it, so a copy selected
    /// since is not what it reads, on a storage worker into one buffer that `charge`, which covers
    /// the copy's exact length, keeps charged.
    pub(in crate::runtime) async fn read_selected_copy(
        &self,
        selected: checkpoint_reader::SelectedCopy,
        charge: Reservation,
    ) -> error_stack::Result<(PersistedRuntimeStateEntry, Reservation), RuntimePersistenceError>
    {
        let checkpoint_reader::SelectedCopy { metadata, reader } = selected;
        self.read_whole(reader, metadata, charge).await
    }

    /// Read all of the copy `metadata` describes from `reader` on a storage worker into one buffer
    /// that `charge`, which covers the copy's exact length, keeps charged.
    async fn read_whole(
        &self,
        mut reader: checkpoint_reader::CheckpointReader,
        metadata: CheckpointMetadata,
        charge: Reservation,
    ) -> error_stack::Result<(PersistedRuntimeStateEntry, Reservation), RuntimePersistenceError>
    {
        let capacity = usize::try_from(metadata.length)
            .map_err(|_| Report::new(RuntimePersistenceError::InvalidCheckpointChunks))?;
        let revision = metadata.revision();
        self.executor
            .run_blocking(charge, move |charge, _cancellation| {
                let mut payload = Vec::new();
                payload.try_reserve_exact(capacity).map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
                })?;
                std::io::Read::read_to_end(&mut reader, &mut payload)
                    .change_context(RuntimePersistenceError::InvalidCheckpointChunks)?;
                Ok::<_, Report<RuntimePersistenceError>>((
                    PersistedRuntimeStateEntry {
                        lineage: revision.lineage,
                        lsm: revision.lsm,
                        payload,
                    },
                    charge,
                ))
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }

    /// Select `copy`, a copy of `placement` this store holds, or has in `whole` when it fits one
    /// chunk, as the placement's checkpoint, and return once that is on stable storage. `charge`
    /// covers the copy until it is selected, and is given back before the store is synchronized.
    /// Returns whether it selected the copy.
    async fn select_held_copy(
        &self,
        placement: &RuntimeStatePlacement,
        copy: &HeldCopy,
        whole: Option<Vec<u8>>,
        charge: Reservation,
        when: CopySelection,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let owned = placement.clone();
        let copy_owned = copy.clone();
        let selected = self
            .executor
            .run_blocking(charge, move |_charge, _cancellation| {
                writer.select_held_copy_now(&owned, &copy_owned, whole, when)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        if selected {
            self.synchronize().await?;
        }
        Ok(selected)
    }
}

/// A copy being received, at most one chunk of which is in memory at a time.
pub(in crate::runtime) struct CopyReceiver {
    store: Arc<RuntimeStateStore>,
    placement: RuntimeStatePlacement,
    held: HeldCopy,
    prefix: Vec<u8>,
    /// What arrived after the last written chunk, less than one chunk.
    pending: Vec<u8>,
    written: u64,
    /// Non-security BLAKE3: checks the received bytes against the copy's description.
    hasher: Box<blake3::Hasher>,
    /// Covers `pending`.
    charge: Reservation,
}

impl CopyReceiver {
    /// A receiver that writes the chunks of `held`, a copy of `placement`, under `prefix`. `charge`
    /// covers the chunk it holds.
    /// Non-security BLAKE3: starts the check of the copy's bytes against its description.
    fn writing(
        store: &Arc<RuntimeStateStore>,
        placement: &RuntimeStatePlacement,
        held: HeldCopy,
        prefix: Vec<u8>,
        charge: Reservation,
    ) -> Self {
        Self {
            store: store.clone(),
            placement: placement.clone(),
            held,
            prefix,
            pending: Vec::with_capacity(
                usize::try_from(charge.bytes())
                    .unwrap_or(RESTORE_STATE_CHUNK_BYTES)
                    .min(RESTORE_STATE_CHUNK_BYTES),
            ),
            written: 0,
            hasher: Box::new(blake3::Hasher::new()),
            charge,
        }
    }

    /// What a receive of the copy `metadata` describes holds in memory: one chunk, or the whole
    /// copy when it is smaller.
    pub(in crate::runtime) fn chunk_charge(metadata: &CheckpointMetadata) -> u64 {
        u64::try_from(RESTORE_STATE_CHUNK_BYTES)
            .verified("the chunk policy fits u64")
            .min(metadata.length)
            .max(1)
    }

    /// The bytes the copy's description still expects.
    pub(in crate::runtime) fn remaining(&self) -> u64 {
        self.held
            .length()
            .checked_sub(self.received())
            .assured("a receive never takes more than its copy's length")
    }

    fn received(&self) -> u64 {
        self.written
            .checked_add(u64::try_from(self.pending.len()).verified("one chunk fits u64"))
            .assured("received bytes fit u64")
    }

    fn keeps_whole(&self) -> bool {
        self.held.length()
            <= u64::try_from(RESTORE_STATE_CHUNK_BYTES).verified("the chunk policy fits u64")
    }

    /// Take `bytes`, the next bytes of the copy, writing each chunk they complete. The caller
    /// never passes more than [`Self::remaining`].
    pub(in crate::runtime) async fn write(
        &mut self,
        mut bytes: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.accept(bytes)?;
        while !bytes.is_empty() {
            bytes = self.fill_pending(bytes);
            if self.pending_is_full() {
                self.write_pending().await?;
            }
        }
        Ok(())
    }

    fn accept(&mut self, bytes: &[u8]) -> error_stack::Result<(), RuntimePersistenceError> {
        if u64::try_from(bytes.len()).verified("a received chunk fits u64") > self.remaining() {
            return Err(Report::new(
                RuntimePersistenceError::InvalidCheckpointChunks,
            ));
        }
        self.hasher.update(bytes);
        Ok(())
    }

    fn fill_pending<'b>(&mut self, bytes: &'b [u8]) -> &'b [u8] {
        let room = RESTORE_STATE_CHUNK_BYTES
            .checked_sub(self.pending.len())
            .verified("a pending chunk is written as soon as it is full");
        let (taken, rest) = bytes.split_at(room.min(bytes.len()));
        self.pending.extend_from_slice(taken);
        rest
    }

    fn pending_is_full(&self) -> bool {
        self.pending.len() == RESTORE_STATE_CHUNK_BYTES && !self.keeps_whole()
    }

    /// Runs one encoder on the storage workers, flushing each full chunk as it is written.
    /// The receiver and its charge stay in the job through cancellation.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the storage caller supplies a measured native encoder")
    )]
    pub(super) async fn write_encoded(
        mut self,
        scratch: Reservation,
        encode: impl FnOnce(
            &mut dyn std::io::Write,
            &Cancellation,
        ) -> Result<(), Report<crate::runtime::SnapshotStagingError>>
        + Send
        + 'static,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let executor = self.store.executor.clone();
        executor
            .run_blocking(scratch, move |_, cancellation| {
                let mut writer = EncodingCopy {
                    receiver: &mut self,
                    cancellation,
                    write_error: None,
                };
                let result = encode(&mut writer, cancellation);
                if let Some(failure) = writer.write_error {
                    return Err(failure);
                }
                result.change_context(RuntimePersistenceError::EncodeState)?;
                Ok(self)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }

    async fn write_pending(&mut self) -> error_stack::Result<(), RuntimePersistenceError> {
        let chunk = std::mem::take(&mut self.pending);
        let length = u64::try_from(chunk.len()).verified("one chunk fits u64");
        let chunks = self.store.checkpoint_chunks.clone();
        let held = self.held.clone();
        let prefix = self.prefix.clone();
        let offset = self.written;
        let executor = self.store.executor.clone();
        let failures = self.store.failures.clone();
        let charge = executor.charge_nothing(self.charge.charge());
        let charge = std::mem::replace(&mut self.charge, charge);
        let (mut chunk, charge) = executor
            .run_blocking(charge, move |charge, _cancellation| {
                let _held = held;
                write_chunk(&failures, &chunks, &prefix, offset, &chunk).map(|()| (chunk, charge))
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        chunk.clear();
        self.pending = chunk;
        self.charge = charge;
        self.written = self
            .written
            .checked_add(length)
            .ok_or(RuntimePersistenceError::InvalidCheckpointChunks)?;
        Ok(())
    }

    /// End the receive: the copy is complete once every described byte arrived and its digest
    /// matches. A copy of at most one chunk is still in memory; a larger one is written.
    pub(in crate::runtime) async fn finish(
        mut self,
    ) -> error_stack::Result<ReceivedCopy, CopyReceiveError> {
        if self.remaining() != 0 {
            return Err(Report::new(CopyReceiveError::Truncated {
                received: self.received(),
            }));
        }
        if self.hasher.finalize().as_bytes() != &self.held.metadata.digest {
            return Err(Report::new(CopyReceiveError::DigestMismatch));
        }
        let whole = if self.keeps_whole() {
            Some(std::mem::take(&mut self.pending))
        } else {
            if !self.pending.is_empty() {
                self.write_pending()
                    .await
                    .change_context(CopyReceiveError::Storage)?;
            }
            None
        };
        Ok(ReceivedCopy {
            store: self.store,
            placement: self.placement,
            held: self.held,
            prefix: self.prefix,
            whole,
            charge: self.charge,
        })
    }
}

/// The synchronous chunk writer for an encoder already running on a storage worker.
struct EncodingCopy<'s> {
    receiver: &'s mut CopyReceiver,
    cancellation: &'s Cancellation,
    write_error: Option<Report<RuntimePersistenceError>>,
}

impl EncodingCopy<'_> {
    fn append(&mut self, mut bytes: &[u8]) -> error_stack::Result<(), RuntimePersistenceError> {
        self.cancellation
            .check()
            .change_context(RuntimePersistenceError::Cancelled)?;
        let receiver = &mut self.receiver;
        receiver.accept(bytes)?;
        while !bytes.is_empty() {
            bytes = receiver.fill_pending(bytes);
            if receiver.pending_is_full() {
                self.cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)?;
                write_chunk(
                    &receiver.store.failures,
                    &receiver.store.checkpoint_chunks,
                    &receiver.prefix,
                    receiver.written,
                    &receiver.pending,
                )?;
                let length = u64::try_from(receiver.pending.len()).verified("one chunk fits u64");
                receiver.written = receiver
                    .written
                    .checked_add(length)
                    .verified("a written chunk ends within the measured payload");
                receiver.pending.clear();
            }
        }
        Ok(())
    }
}

impl std::io::Write for EncodingCopy<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if let Err(error) = self.append(bytes) {
            self.write_error = Some(error);
            return Err(std::io::Error::other(
                "could not write the checkpoint chunk",
            ));
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Why a received copy did not become complete.
#[derive(Debug, thiserror::Error)]
pub(in crate::runtime) enum CopyReceiveError {
    #[error("the copy ended after {received} bytes, before its described length")]
    Truncated { received: u64 },
    #[error("the received copy does not have its described digest")]
    DigestMismatch,
    #[error("the received copy could not be written")]
    Storage,
}

/// A received copy whose length and digest match its description, still held.
///
/// It keeps the charge of its receive until its last bytes are written. Synchronizing the store
/// takes no additional memory admission.
pub(in crate::runtime) struct ReceivedCopy {
    store: Arc<RuntimeStateStore>,
    placement: RuntimeStatePlacement,
    held: HeldCopy,
    prefix: Vec<u8>,
    /// The whole copy, when it fits one chunk and was never written.
    whole: Option<Vec<u8>>,
    /// Covers `whole`.
    charge: Reservation,
}

impl std::fmt::Debug for ReceivedCopy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReceivedCopy")
            .field("placement", &self.placement)
            .field("metadata", &self.held.metadata)
            .finish_non_exhaustive()
    }
}

impl ReceivedCopy {
    /// The placement the copy belongs to on this node.
    pub(in crate::runtime) fn placement(&self) -> &RuntimeStatePlacement {
        &self.placement
    }

    pub(in crate::runtime) fn metadata(&self) -> CheckpointMetadata {
        self.held.metadata
    }

    /// Select the copy as its placement's checkpoint unless the placement already selects this
    /// revision or a newer one, or a restore replaced the namespace the copy began in, and return
    /// once that is on stable storage. Returns the revision selected, or `None` when the placement
    /// kept what it had. A copy of at most one chunk is stored whole.
    pub(in crate::runtime) async fn install_if_newer(
        self,
    ) -> error_stack::Result<Option<nervix_models::CheckpointRevision>, RuntimePersistenceError>
    {
        let revision = self.held.metadata.revision();
        let installed = self.install(CopySelection::Newer).await?;
        Ok(installed.then_some(revision))
    }

    /// Select the copy as its placement's checkpoint whatever revision the placement held before,
    /// as a key that moved into a placement holding no live state is, and return once that is on
    /// stable storage. A copy of at most one chunk is stored whole.
    pub(in crate::runtime) async fn install_replacing(
        self,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.install(CopySelection::Replace).await.map(|_| ())
    }

    /// Select the copy as its placement's checkpoint unless `when` lets the placement keep the one
    /// it selects. Returns once a selection is on stable storage, and whether there was one.
    pub(super) async fn install(
        self,
        when: CopySelection,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let Self {
            store,
            placement,
            held,
            prefix: _,
            whole,
            charge,
        } = self;
        store
            .select_held_copy(&placement, &held, whole, charge, when)
            .await
    }

    /// Keep the copy held in chunks, writing the one chunk of a copy that fits one, and return it
    /// once it is on stable storage.
    pub(in crate::runtime) async fn into_held(
        self,
    ) -> error_stack::Result<HeldCopy, RuntimePersistenceError> {
        let Self {
            store,
            placement: _,
            held,
            prefix,
            whole,
            charge,
        } = self;
        match whole {
            Some(payload) => {
                let chunks = store.checkpoint_chunks.clone();
                let failures = store.failures.clone();
                let written = held.clone();
                store
                    .executor
                    .run_blocking(charge, move |_charge, _cancellation| {
                        let _written = written;
                        write_chunks(&failures, &chunks, &prefix, &payload, &mut || Ok(()))
                    })
                    .await
                    .change_context(RuntimePersistenceError::StorageExecution)??;
            }
            // Every byte of the copy is written.
            None => drop(charge),
        }
        store.synchronize().await?;
        Ok(held)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{
        DomainName, ModelKind, ModelName, SchemaFingerprint, SettingDefinition as _,
    };

    use super::*;
    use crate::runtime::RestoreStagingMaxBytes;

    fn store(path: &std::path::Path) -> Arc<RuntimeStateStore> {
        let db = Database::builder(path)
            .open()
            .assured("the state database opens");
        Arc::new(
            RuntimeStateStore::from_database(
                db,
                Executor::default(),
                RestoreStagingMaxBytes::default_value(&()).as_u64(),
                nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
            )
            .assured("the state store opens"),
        )
    }

    fn placement() -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("testing").assured("the domain name is valid"),
            state: RuntimeState::Deduplicator {
                schema: SchemaFingerprint::from_digest([3; 32]),
            },
            kind: ModelKind::Deduplicator,
            identifier: ModelName::parse("orders").assured("the model name is valid"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        }
    }

    fn metadata(lsm: u64, payload: &[u8]) -> CheckpointMetadata {
        CheckpointMetadata {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm,
            length: u64::try_from(payload.len()).assured("the payload length fits"),
            digest: *blake3::hash(payload).as_bytes(),
        }
    }

    /// A payload several chunks long whose bytes differ from chunk to chunk.
    fn payload(chunks: usize, tail: usize) -> Vec<u8> {
        (0..chunks * RESTORE_STATE_CHUNK_BYTES + tail)
            .map(|index| u8::try_from(index % 251).assured("a residue fits a byte"))
            .collect()
    }

    fn chunk_keys(store: &RuntimeStateStore) -> usize {
        store
            .checkpoint_chunks
            .len()
            .assured("the chunk count reads")
    }

    /// The key and value bytes every stored chunk takes, as a removal counts them.
    fn chunk_bytes(store: &RuntimeStateStore) -> u64 {
        store.checkpoint_chunks.iter().fold(0_u64, |total, item| {
            let (key, value) = item.into_inner().assured("a chunk reads");
            let bytes = u64::try_from(key.len() + value.len()).verified("one chunk fits u64");
            total.checked_add(bytes).assured("the chunk bytes fit u64")
        })
    }

    /// A receive of a larger copy writes each chunk as it completes and holds less than one
    /// chunk between writes, however the bytes arrive.
    #[nervix_primitives::test]
    async fn a_receive_holds_at_most_one_chunk_and_writes_the_rest() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(directory.path());
        let placement = placement();
        let bytes = payload(3, 513);
        let mut receiver = RuntimeStateStore::receive_copy(&store, &placement, metadata(4, &bytes))
            .await
            .assured("the receive begins");
        for piece in bytes.chunks(10_007) {
            receiver.write(piece).await.assured("a piece is received");
            assert!(receiver.pending.len() < RESTORE_STATE_CHUNK_BYTES);
            assert!(
                store.executor.data_memory().total_bytes
                    <= u64::try_from(RESTORE_STATE_CHUNK_BYTES).assured("the chunk fits u64"),
                "a receive charges one chunk, not the copy"
            );
        }
        let received = receiver
            .finish()
            .await
            .assured("the complete copy verifies");
        assert_eq!(chunk_keys(&store), 4, "every chunk of the copy is written");
        assert_eq!(
            received
                .install_if_newer()
                .await
                .assured("the copy installs"),
            Some(nervix_models::CheckpointRevision::new(
                nervix_models::CheckpointLineage::new(0),
                4,
            ))
        );
        assert_eq!(
            store
                .latest_snapshot(&placement)
                .assured("the installed checkpoint reads"),
            Some(PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 4,
                payload: bytes,
            })
        );
    }

    #[nervix_primitives::test]
    async fn a_copy_of_exactly_one_chunk_installs_every_byte() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(directory.path());
        let placement = placement();
        let bytes = payload(1, 0);
        let mut receiver = RuntimeStateStore::receive_copy(&store, &placement, metadata(1, &bytes))
            .await
            .assured("the receive begins");
        for piece in bytes.chunks(10_007) {
            receiver
                .write(piece)
                .await
                .assured("the checkpoint piece arrives");
        }
        receiver
            .finish()
            .await
            .assured("the whole checkpoint verifies")
            .install_replacing()
            .await
            .assured("the checkpoint installs");
        let installed = store
            .latest_snapshot(&placement)
            .assured("the checkpoint reads")
            .assured("the checkpoint is selected");
        assert_eq!(installed.payload, bytes);
        assert_eq!(
            chunk_keys(&store),
            0,
            "the whole checkpoint is stored inline"
        );
        assert_eq!(store.executor.data_memory().total_bytes, 0);
    }

    /// A copy whose bytes do not have the described digest never becomes the placement's
    /// checkpoint: the placement keeps the one it held.
    #[nervix_primitives::test]
    async fn a_copy_with_another_digest_leaves_the_previous_checkpoint() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(directory.path());
        let placement = placement();
        store
            .persist_latest_snapshot(&placement, 1, b"previous")
            .assured("the previous checkpoint persists");
        let bytes = payload(2, 7);
        let mut described = metadata(2, &bytes);
        described.digest[0] ^= 1;
        let mut receiver = RuntimeStateStore::receive_copy(&store, &placement, described)
            .await
            .assured("the receive begins");
        receiver.write(&bytes).await.assured("every byte arrives");
        let refused = receiver
            .finish()
            .await
            .expect_err("a copy with another digest is refused");
        assert!(matches!(
            refused.current_context(),
            CopyReceiveError::DigestMismatch
        ));
        assert_eq!(
            store
                .latest_snapshot(&placement)
                .assured("the previous checkpoint reads"),
            Some(PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 1,
                payload: b"previous".to_vec(),
            })
        );
    }

    /// A transfer cut short leaves the previous checkpoint in place. Its chunks are held while the
    /// receive lives, so a sweep keeps them, and reclaimed once it ends.
    #[nervix_primitives::test]
    async fn a_cut_receive_keeps_the_previous_checkpoint_and_is_reclaimed_once_it_ends() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(directory.path());
        let placement = placement();
        store
            .persist_latest_snapshot(&placement, 1, b"previous")
            .assured("the previous checkpoint persists");
        let bytes = payload(4, 0);
        let mut receiver = RuntimeStateStore::receive_copy(&store, &placement, metadata(2, &bytes))
            .await
            .assured("the receive begins");
        receiver
            .write(&bytes[..2 * RESTORE_STATE_CHUNK_BYTES])
            .await
            .assured("half of the copy arrives");
        assert_eq!(chunk_keys(&store), 2);
        store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("a sweep runs");
        assert_eq!(
            chunk_keys(&store),
            2,
            "a sweep keeps the chunks of a live receive"
        );
        let cut = receiver
            .finish()
            .await
            .expect_err("a cut copy is incomplete");
        assert!(matches!(
            cut.current_context(),
            CopyReceiveError::Truncated { .. }
        ));
        store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("a sweep runs");
        assert_eq!(
            chunk_keys(&store),
            0,
            "the ended receive's chunks are reclaimed"
        );
        assert_eq!(
            store
                .latest_snapshot(&placement)
                .assured("the previous checkpoint reads")
                .map(|snapshot| snapshot.lsm),
            Some(1)
        );
    }

    /// A receive that ends while a storage thread writes one of its chunks leaves that write
    /// running. The copy stays held until the chunk landed, so what reclaims the released copy
    /// finds it. Each receive ends a little later after its write began than the one before.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_receive_that_ends_in_a_write_leaves_no_chunk_behind() {
        // The one storage thread runs its jobs one after another, so a job that ran shows that the
        // write before it has ended.
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .assured("the test runtime opens");
        runtime.block_on(async {
            let directory = tempfile::tempdir().assured("the test directory opens");
            let store = store(directory.path());
            let placement = placement();
            let bytes = payload(1, 1);
            let mut released = store.staging_signals().subscribe();
            let mut ended_in_a_write = 0_u32;
            for step in 0..100 {
                let mut receiver =
                    RuntimeStateStore::receive_copy(&store, &placement, metadata(step, &bytes))
                        .await
                        .assured("the receive begins");
                let written_for = std::time::Duration::from_micros(2 * step);
                {
                    let chunk = &bytes[..RESTORE_STATE_CHUNK_BYTES];
                    let mut write = std::pin::pin!(receiver.write(chunk));
                    match futures_util::poll!(write.as_mut()) {
                        std::task::Poll::Pending => {
                            ended_in_a_write += 1;
                            let began = nervix_primitives::time::Instant::now();
                            while began.elapsed() < written_for {
                                std::hint::spin_loop();
                            }
                        }
                        // The storage thread was done before this looked, so this receive ends
                        // behind its write.
                        std::task::Poll::Ready(written) => {
                            written.assured("the chunk is written");
                        }
                    }
                }
                drop(receiver);
                released
                    .changed()
                    .await
                    .assured("the store keeps its signals");
                let ended = store.staging_signals().take().released;
                store
                    .reclaim_released_copies(&ended, || Ok(()))
                    .assured("the released copy is reclaimed");
                store
                    .executor
                    .run_blocking(
                        store
                            .executor
                            .charge_nothing(nervix_execution::DataKind::Quiesce),
                        |_charge, _cancellation| (),
                    )
                    .await
                    .assured("the storage thread runs the next job");
                assert_eq!(
                    chunk_keys(&store),
                    0,
                    "a chunk landed after its copy was reclaimed, in a receive that ended \
                     {written_for:?} after its write began"
                );
            }
            assert!(
                ended_in_a_write > 0,
                "every write ended before its receive did"
            );
        });
    }

    /// What becomes of a received copy.
    #[derive(Debug, Clone, Copy)]
    enum CopyEnd {
        Held,
        InstalledIfNewer,
        InstalledReplacing,
    }

    impl CopyEnd {
        async fn of(self, received: ReceivedCopy) {
            match self {
                Self::Held => {
                    let held = received.into_held().await.assured("the copy is held");
                    drop(held);
                }
                Self::InstalledIfNewer => {
                    let installed = received
                        .install_if_newer()
                        .await
                        .assured("the copy installs");
                    assert!(installed.is_some(), "the placement held no checkpoint");
                }
                Self::InstalledReplacing => received
                    .install_replacing()
                    .await
                    .assured("the copy installs"),
            }
        }
    }

    /// A copy synchronizes the store as it ends, which takes memory of the class its receive was
    /// charged to, behind every request that already waits for the class. One for the whole class
    /// is served only once the copy gave its own charge back, so a copy that kept it would wait for
    /// ever. The paused clock reaches the limit as soon as nothing can go on.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_received_copy_ends_behind_a_request_for_all_the_memory_it_holds_some_of() {
        for end in [
            CopyEnd::Held,
            CopyEnd::InstalledIfNewer,
            CopyEnd::InstalledReplacing,
        ] {
            for (stored, bytes) in [("whole", payload(0, 513)), ("in pieces", payload(2, 513))] {
                let directory = tempfile::tempdir().assured("the test directory opens");
                let store = store(directory.path());
                let placement = placement();
                let mut receiver =
                    RuntimeStateStore::receive_copy(&store, &placement, metadata(4, &bytes))
                        .await
                        .assured("the receive begins");
                receiver.write(&bytes).await.assured("every byte arrives");
                let received = receiver
                    .finish()
                    .await
                    .assured("the complete copy verifies");
                let executor = store.executor.clone();
                let request = nervix_primitives::task::spawn(async move {
                    let all = executor.budget_capacity(nervix_execution::DataKind::Quiesce);
                    drop(
                        executor
                            .reserve(nervix_execution::DataKind::Quiesce, all)
                            .await
                            .assured("the class can hold all of itself"),
                    );
                });
                nervix_primitives::task::yield_now().await;
                assert!(!request.is_finished(), "the copy holds some of the class");

                let ended = nervix_primitives::time::timeout(
                    std::time::Duration::from_secs(60),
                    end.of(received),
                )
                .await;

                assert!(
                    ended.is_ok(),
                    "a copy stored {stored} waits for ever before it is {end:?}"
                );
                request.await.assured("the request is served");
            }
        }
    }

    /// A restore can publish a domain's state while a copy of one of its placements arrives. The
    /// copy belongs to the state the restore replaced. A replica's then changes nothing. A moved
    /// key's is refused, because its move must not take it for stored. A copy that its receive kept
    /// in memory, as it fits one chunk, ends as a larger one does.
    #[nervix_primitives::test]
    async fn a_copy_overtaken_by_a_restore_is_never_selected() {
        for bytes in [payload(0, 513), payload(2, 513)] {
            let directory = tempfile::tempdir().assured("the test directory opens");
            let store = store(directory.path());
            let placement = placement();
            let received = async || {
                let mut receiver =
                    RuntimeStateStore::receive_copy(&store, &placement, metadata(9, &bytes))
                        .await
                        .assured("the receive begins");
                receiver.write(&bytes).await.assured("every byte arrives");
                receiver
                    .finish()
                    .await
                    .assured("the complete copy verifies")
            };
            let replicas = received().await;
            let moved = received().await;
            let restored = payload(1, 3);
            super::super::maintenance::tests::publish_restored(&store, &placement, &restored);

            let installed = replicas
                .install_if_newer()
                .await
                .assured("a copy that has nothing left to do is no failure");
            assert_eq!(installed, None);
            let refused = moved
                .install_replacing()
                .await
                .expect_err("the moved copy's state is gone");
            assert!(
                matches!(
                    refused.current_context(),
                    RuntimePersistenceError::StalePreparedCopies
                ),
                "{refused:#}"
            );
            let kept = store
                .latest_snapshot(&placement)
                .assured("the restored checkpoint reads")
                .assured("the restored checkpoint is selected");
            assert_eq!(kept.payload, restored);
        }
    }

    /// Selecting a newer checkpoint in pieces removes the chunks of the one it replaces, unless a
    /// preparation still holds them.
    #[nervix_primitives::test]
    async fn a_replaced_copy_is_removed_unless_something_holds_it() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(directory.path());
        let placement = placement();
        let first = payload(2, 1);
        store
            .persist_latest_snapshot(&placement, 1, &first)
            .assured("the first checkpoint persists");
        assert_eq!(chunk_keys(&store), 3);
        let held = store
            .write_held_copy(
                &placement,
                PersistedRuntimeStateEntry {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: 1,
                    payload: first.clone(),
                },
                store
                    .executor
                    .charge_nothing(nervix_execution::DataKind::Quiesce),
            )
            .await
            .assured("a preparation holds the same copy");
        let second = payload(1, 3);
        store
            .persist_latest_snapshot(&placement, 2, &second)
            .assured("the second checkpoint persists");
        assert_eq!(chunk_keys(&store), 5, "the held copy keeps its chunks");
        drop(held);
        let third = payload(1, 9);
        store
            .persist_latest_snapshot(&placement, 3, &third)
            .assured("the third checkpoint persists");
        store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("a sweep runs");
        assert_eq!(
            chunk_keys(&store),
            2,
            "only the selected checkpoint's chunks remain"
        );
        assert_eq!(
            store
                .latest_snapshot(&placement)
                .assured("the third checkpoint reads"),
            Some(PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 3,
                payload: third,
            })
        );
    }

    /// A copy kept for a node that was told of it stays readable whatever the placement selects
    /// afterwards. One stored in pieces is kept where it is and one stored whole as a chunk of its
    /// own, and either is reclaimed once nothing keeps it.
    #[nervix_primitives::test]
    async fn a_kept_copy_stays_readable_after_newer_ones_are_selected() {
        struct StoredForm {
            name: &'static str,
            bytes: Vec<u8>,
            kept_chunks: usize,
        }
        for form in [
            StoredForm {
                name: "whole",
                bytes: payload(0, 513),
                kept_chunks: 1,
            },
            StoredForm {
                name: "whole and exactly one chunk long",
                bytes: payload(1, 0),
                kept_chunks: 1,
            },
            StoredForm {
                name: "in pieces",
                bytes: payload(2, 513),
                kept_chunks: 3,
            },
        ] {
            let directory = tempfile::tempdir().assured("the test directory opens");
            let store = store(directory.path());
            let placement = placement();
            store
                .persist_latest_snapshot(&placement, 1, &form.bytes)
                .assured("the described checkpoint persists");
            let kept = store
                .keep_selected(&placement, metadata(1, &form.bytes))
                .await
                .assured("the store keeps the described copy")
                .assured("the placement selects the described copy");
            for revision in 2..=3 {
                store
                    .persist_latest_snapshot(&placement, revision, b"newer")
                    .assured("a newer checkpoint persists");
            }
            assert_eq!(
                store.chunks_after_a_sweep(),
                form.kept_chunks,
                "a copy stored {} is kept once",
                form.name
            );
            let (read, _charge) = store
                .read_held_copy(
                    &placement,
                    &kept,
                    store
                        .executor
                        .charge_nothing(nervix_execution::DataKind::Quiesce),
                )
                .await
                .assured("the kept copy reads");
            assert_eq!(
                read,
                PersistedRuntimeStateEntry {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: 1,
                    payload: form.bytes,
                },
                "a copy stored {} reads as it was described",
                form.name
            );
            drop(kept);
            assert_eq!(
                store.chunks_after_a_sweep(),
                0,
                "a copy stored {} is reclaimed once nothing keeps it",
                form.name
            );
        }
    }

    /// Only the copy the placement selects can be kept. A copy a newer one replaced is gone, and
    /// asking to keep it writes nothing.
    #[nervix_primitives::test]
    async fn a_copy_the_placement_no_longer_selects_is_not_kept() {
        for replaced in [payload(0, 513), payload(2, 513)] {
            let directory = tempfile::tempdir().assured("the test directory opens");
            let store = store(directory.path());
            let placement = placement();
            let described = metadata(1, &replaced);
            let absent = store
                .keep_selected(&placement, described)
                .await
                .assured("the empty placement reads");
            assert!(absent.is_none(), "an empty placement has no copy to keep");
            store
                .persist_latest_snapshot(&placement, 1, &replaced)
                .assured("the described checkpoint persists");
            store
                .persist_latest_snapshot(&placement, 2, b"newer")
                .assured("a newer checkpoint persists");
            let gone = store
                .keep_selected(&placement, described)
                .await
                .assured("the placement reads");
            assert!(gone.is_none(), "a replaced copy can't be kept any longer");
            assert_eq!(
                chunk_keys(&store),
                0,
                "nothing is written for a copy that is gone"
            );
        }
    }

    /// The chunk set a newer checkpoint replaced is removed by its header switch, and the next
    /// completed sweep reports its bytes as reclaimed, once.
    #[nervix_primitives::test]
    async fn a_sweep_reports_the_chunk_sets_a_header_switch_removed() {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(directory.path());
        let placement = placement();
        store
            .persist_latest_snapshot(&placement, 1, &payload(2, 1))
            .assured("the first checkpoint persists");
        let replaced = chunk_bytes(&store);
        store
            .persist_latest_snapshot(&placement, 2, &payload(1, 3))
            .assured("the second checkpoint persists");
        assert_eq!(
            chunk_keys(&store),
            2,
            "the header switch removed the first chunk set"
        );
        let swept = store
            .reclaim_restore_staging(|_, _| true, || Ok(()))
            .assured("a sweep runs");
        assert_eq!(
            swept.reclaimed_bytes, replaced,
            "the sweep reports the chunk set the second checkpoint replaced"
        );
        let again = store
            .reclaim_restore_staging(|_, _| true, || Ok(()))
            .assured("a second sweep runs");
        assert_eq!(
            again.reclaimed_bytes, 0,
            "a replaced chunk set is reported once"
        );
    }
}
