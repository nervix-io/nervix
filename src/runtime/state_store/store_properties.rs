//! Checkpoints stored through a node's runtime-state store and read back, inline or in chunks.
//!
//! Layer: test harness.
//! - **Owns.** Generated checkpoints of every placement in one domain, stored whole, from a buffer
//!   its readers share, as a chunked stream or in a published restore generation, with lengths at
//!   and between the chunk boundaries, beside checkpoints a cut of that domain never lists; their
//!   reads through the latest-snapshot read, the streaming reader and a backup cut's listing,
//!   before and after the database reopens; and what a purge of the domain leaves.
//! - **Depends on.** The runtime-state store, its checkpoint writers and readers, a temporary
//!   database, and the vocabulary generators.
//! - **Must not know.** Replication, assignment authority, or what a payload encodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::BTreeMap,
    io::{Cursor, Read as _},
};

use ahash::HashSet;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_interconnect::backup::RestoreStateInventory;
use nervix_models::{RestoreStateAuthority, SettingDefinition as _};

use super::{
    checkpoint_reader::ListedCheckpoint,
    generation::{CheckpointMetadata, RESTORE_STATE_CHUNK_BYTES, StateNamespace},
    key_properties::generated_placement,
    *,
};
use crate::runtime::RestoreStagingMaxBytes;

/// A payload length at, beside, or between the chunk boundaries a stream is cut at, or empty.
fn payload_length(arbitrary: &mut Arbitrary<'_>) -> usize {
    let chunk = RESTORE_STATE_CHUNK_BYTES;
    let lengths = [
        0,
        1,
        chunk - 1,
        chunk,
        chunk + 1,
        2 * chunk - 1,
        2 * chunk,
        2 * chunk + 1,
    ];
    if arbitrary.entropy().flag() {
        arbitrary.entropy().pick(lengths)
    } else {
        arbitrary.entropy().count(3 * chunk)
    }
}

/// `length` bytes that differ from offset to offset, so a chunk stored at the wrong offset or a
/// lost chunk changes what reads back.
fn payload(arbitrary: &mut Arbitrary<'_>) -> Vec<u8> {
    let length = payload_length(arbitrary);
    let mut state = arbitrary.entropy().any_u64() | 1;
    let mut payload = Vec::with_capacity(length);
    for _ in 0..length {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        payload.push(state.to_le_bytes()[0]);
    }
    payload
}

/// The runtime a case waits for its bounded storage jobs on.
fn storage_runtime() -> nervix_primitives::runtime::Runtime {
    nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the case runtime opens")
}

fn open_store(path: &std::path::Path) -> RuntimeStateStore {
    let database = Database::builder(path)
        .open()
        .assured("a temporary test directory holds a database");
    RuntimeStateStore::from_database(
        database,
        nervix_execution::Executor::default(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
        nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
    )
    .assured("a new test database opens as a runtime-state store")
}

/// How a generated checkpoint reaches the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writer {
    /// A sealed snapshot, stored whole beside its header when it fits one chunk and in chunks
    /// otherwise.
    Sealed,
    /// A buffer its other readers go on sharing, such as a guest's save, stored in the same two
    /// forms as a sealed snapshot.
    Shared,
    /// A periodic checkpoint stream, stored in chunks.
    Streamed,
    /// A restore's staged checkpoint, stored in chunks and selected when its generation publishes.
    Restored,
}

/// One generated checkpoint, the placement it is stored for and how it reaches the store.
struct GeneratedCheckpoint {
    placement: RuntimeStatePlacement,
    lsm: u64,
    payload: Vec<u8>,
    writer: Writer,
}

impl GeneratedCheckpoint {
    fn length(&self) -> u64 {
        u64::try_from(self.payload.len()).assured("a payload length fits in u64")
    }

    /// Non-security BLAKE3: identifies controlled generated checkpoint bytes in this fixture.
    fn metadata(&self) -> CheckpointMetadata {
        CheckpointMetadata {
            lineage: self.placement.checkpoint_lineage.current(),
            lsm: self.lsm,
            length: self.length(),
            digest: *blake3::hash(&self.payload).as_bytes(),
        }
    }

    /// What a backup cut charges for the stored checkpoint: an inline checkpoint's whole stored
    /// value, which holds the payload beside its header, or a chunked checkpoint's payload.
    fn stored_bytes(&self) -> u64 {
        match self.writer {
            Writer::Sealed | Writer::Shared if self.payload.len() <= RESTORE_STATE_CHUNK_BYTES => {
                let entry = PersistedRuntimeStateEntry {
                    lineage: self.placement.checkpoint_lineage.current(),
                    lsm: self.lsm,
                    payload: self.payload.clone(),
                };
                let stored = StoredCheckpoint::Inline(entry)
                    .encode()
                    .assured("an inline checkpoint of a bounded payload encodes");
                u64::try_from(stored.len()).assured("a stored value's length fits in u64")
            }
            Writer::Sealed | Writer::Shared | Writer::Streamed | Writer::Restored => self.length(),
        }
    }
}

/// One domain's generated checkpoints, keyed by where its active namespace stores them, and the
/// restore generation published for the domain, if any.
struct GeneratedDomain {
    domain: DomainName,
    restore: Option<RestoreStateAuthority>,
    checkpoints: BTreeMap<Vec<u8>, GeneratedCheckpoint>,
}

/// The namespace that is active for a domain once the generation of `restore` was published for
/// it, or the initial one without a restore.
fn active_namespace(restore: Option<&RestoreStateAuthority>) -> StateNamespace {
    match restore {
        Some(authority) => StateNamespace::Restored(authority.generation),
        None => StateNamespace::Initial,
    }
}

impl GeneratedDomain {
    /// Up to three placements of one domain, each with a checkpoint stored whole, from a shared
    /// buffer or as a stream, or, when the domain has a published restore generation, staged in it.
    fn generated(arbitrary: &mut Arbitrary<'_>) -> Self {
        let first = generated_placement(arbitrary);
        let domain = first.domain.clone();
        let restore = if arbitrary.entropy().flag() {
            Some(arbitrary.restore_state_authority())
        } else {
            None
        };
        let namespace = active_namespace(restore.as_ref());
        let mut placements = vec![first];
        let count = arbitrary
            .entropy()
            .positive_count(nonzero_ext::nonzero!(3_usize));
        for _ in 1..count {
            placements.push(generated_placement(arbitrary));
        }
        let mut checkpoints = BTreeMap::new();
        for mut placement in placements {
            placement.domain = domain.clone();
            placement
                .checkpoint_lineage
                .store(nervix_models::CheckpointLineage::new(
                    arbitrary.entropy().any_u64(),
                ));
            let writer = if restore.is_some() {
                arbitrary.entropy().pick([
                    Writer::Sealed,
                    Writer::Shared,
                    Writer::Streamed,
                    Writer::Restored,
                ])
            } else {
                arbitrary
                    .entropy()
                    .pick([Writer::Sealed, Writer::Shared, Writer::Streamed])
            };
            let lsm = arbitrary.entropy().any_u64();
            let payload = payload(arbitrary);
            let key = namespace
                .key(&placement)
                .assured("a generated placement stays inside the key bound");
            // A placement generated twice keeps its first checkpoint.
            checkpoints
                .entry(key)
                .or_insert_with(|| GeneratedCheckpoint {
                    placement,
                    lsm,
                    payload,
                    writer,
                });
        }
        Self {
            domain,
            restore,
            checkpoints,
        }
    }

    /// Stores every checkpoint: the staged ones first, in the restore generation that then
    /// publishes, and the others through the writers of the namespace that is active after it.
    fn store(&self, store: &RuntimeStateStore, runtime: &nervix_primitives::runtime::Runtime) {
        if let Some(authority) = &self.restore {
            let mut inventory = RestoreStateInventory::default();
            for checkpoint in self.checkpoints.values() {
                if checkpoint.writer != Writer::Restored {
                    continue;
                }
                store
                    .stage_restored_checkpoint(
                        authority,
                        &checkpoint.placement,
                        checkpoint.metadata(),
                        checkpoint.payload.as_slice(),
                        || Ok(()),
                    )
                    .assured("a bounded checkpoint stages in its restore generation");
                inventory.checkpoints = inventory
                    .checkpoints
                    .checked_add(1)
                    .assured("a case stages at most three checkpoints");
                inventory.payload_bytes = inventory
                    .payload_bytes
                    .checked_add(checkpoint.length())
                    .assured("a case stages at most three bounded payloads");
            }
            store
                .publish_restored_state(&self.domain, authority, inventory, || Ok(()))
                .assured("a complete restore generation publishes");
        }
        for checkpoint in self.checkpoints.values() {
            match checkpoint.writer {
                Writer::Sealed => store
                    .publish_sealed_snapshot(
                        &checkpoint.placement,
                        checkpoint.lsm,
                        &checkpoint.payload,
                    )
                    .assured("a bounded sealed checkpoint stores"),
                Writer::Shared => {
                    let written = runtime
                        .block_on(store.persist_shared_snapshot(
                            &checkpoint.placement,
                            CheckpointRevision::new(
                                checkpoint.placement.checkpoint_lineage.current(),
                                checkpoint.lsm,
                            ),
                            checkpoint.payload.clone(),
                        ))
                        .assured("a bounded shared checkpoint stores");
                    assert!(written, "the placement holds no newer checkpoint");
                }
                Writer::Streamed => store
                    .checkpoint_stream_writer()
                    .publish_checkpoint_stream(
                        &checkpoint.placement,
                        checkpoint.metadata(),
                        Cursor::new(checkpoint.payload.clone()),
                        || Ok(()),
                    )
                    .assured("a bounded checkpoint stream publishes"),
                Writer::Restored => {}
            }
        }
    }

    /// Stores checkpoints a cut of this domain never lists: one of its placements in a later
    /// restore generation that is staged but never published, and in another domain.
    fn store_unlisted(&self, store: &RuntimeStateStore, arbitrary: &mut Arbitrary<'_>) {
        let Some(first) = self.checkpoints.values().next() else {
            return;
        };
        let staged = match &self.restore {
            Some(published) => published.generation.checked_add(1),
            None => Some(arbitrary.entropy().any_u64()),
        };
        if let Some(generation) = staged {
            let mut authority = arbitrary.restore_state_authority();
            authority.generation = generation;
            let unlisted = GeneratedCheckpoint {
                placement: first.placement.clone(),
                lsm: arbitrary.entropy().any_u64(),
                payload: payload(arbitrary),
                writer: Writer::Restored,
            };
            store
                .stage_restored_checkpoint(
                    &authority,
                    &unlisted.placement,
                    unlisted.metadata(),
                    unlisted.payload.as_slice(),
                    || Ok(()),
                )
                .assured("a bounded checkpoint stages in an unpublished generation");
        }
        let other: DomainName = arbitrary.rule_name();
        if other != self.domain {
            let mut placement = first.placement.clone();
            placement.domain = other;
            store
                .publish_sealed_snapshot(&placement, first.lsm, &payload(arbitrary))
                .assured("a bounded checkpoint of another domain stores inline");
        }
    }

    /// Asserts that `store` reads every checkpoint back through the latest-snapshot read and the
    /// streaming reader, and that a backup cut of the domain lists exactly these checkpoints, in
    /// key order and filtered by the kinds it selects, each reading back whole through every
    /// reader a listing offers.
    fn assert_reads_back(&self, store: &RuntimeStateStore) {
        let mut kinds = HashSet::default();
        for checkpoint in self.checkpoints.values() {
            assert_checkpoint_reads_back(store, checkpoint);
            kinds.insert(checkpoint.placement.state.kind());
        }
        let kinds = kinds.into_iter().collect::<Vec<_>>();
        let listed = store
            .snapshot_backup_domain(&self.domain, &kinds)
            .assured("a cut of the stored domain lists its checkpoints")
            .checkpoints;
        assert_eq!(listed.len(), self.checkpoints.len());
        for (listed, expected) in listed.iter().zip(self.checkpoints.values()) {
            assert_listed(listed, expected);
        }

        let Some(first) = self.checkpoints.values().next() else {
            return;
        };
        let selected = first.placement.state.kind();
        let listed = store
            .snapshot_backup_domain(&self.domain, &[selected])
            .assured("a cut of one kind lists its checkpoints")
            .checkpoints;
        let mut expected = Vec::new();
        for checkpoint in self.checkpoints.values() {
            if checkpoint.placement.state.kind() == selected {
                expected.push(checkpoint);
            }
        }
        assert_eq!(listed.len(), expected.len());
        for (listed, expected) in listed.iter().zip(expected) {
            assert_listed_placement(listed, expected);
        }
    }

    /// Purges the domain, as a schedule that names none of its state does, and asserts that
    /// reclaiming exactly what the purge announced leaves no header, index entry or chunk of the
    /// domain in its active namespace.
    fn assert_purge_leaves_nothing(&self, store: &RuntimeStateStore) {
        store
            .purge_stale_state_identities(&self.domain, &HashMap::default())
            .assured("the purge of a stored domain completes");
        let announced = store.staging_signals().take().released;
        store
            .reclaim_released_copies(&announced, || Ok(()))
            .assured("the chunk sets a purge announced are reclaimed");
        let prefix = active_namespace(self.restore.as_ref()).prefix(&self.domain);
        for keyspace in [&store.latest, &store.lsm_index, &store.checkpoint_chunks] {
            assert!(
                keyspace.prefix(&prefix).next().is_none(),
                "a purged domain leaves nothing in its active namespace"
            );
        }
    }
}

/// Asserts that both readers of `store` return exactly the checkpoint's payload at its revision.
fn assert_checkpoint_reads_back(store: &RuntimeStateStore, checkpoint: &GeneratedCheckpoint) {
    let latest = store
        .latest_snapshot(&checkpoint.placement)
        .assured("a stored checkpoint reads back")
        .verified("the checkpoint was stored for this placement above");
    assert_eq!(
        (latest.lineage, latest.lsm),
        (
            checkpoint.placement.checkpoint_lineage.current(),
            checkpoint.lsm
        )
    );
    assert_eq!(latest.payload, checkpoint.payload);
    let mut reader = store
        .checkpoint_reader(&checkpoint.placement)
        .assured("a stored checkpoint opens for reading")
        .verified("the checkpoint was stored for this placement above");
    assert_eq!(reader.remaining(), checkpoint.length());
    let mut read = Vec::new();
    reader
        .read_to_end(&mut read)
        .assured("a stored checkpoint reads to its end");
    assert_eq!(read, checkpoint.payload);
}

/// Asserts that a listed checkpoint names the placement `expected` is stored for and charges its
/// stored bytes.
fn assert_listed_placement(listed: &ListedCheckpoint, expected: &GeneratedCheckpoint) {
    assert_eq!(listed.placement.state, expected.placement.state);
    assert_eq!(listed.placement.kind, expected.placement.kind);
    assert_eq!(listed.placement.identifier, expected.placement.identifier);
    assert_eq!(
        listed.placement.branch,
        expected
            .placement
            .branch_key
            .as_ref()
            .map(BranchKey::fingerprint)
    );
    assert_eq!(
        listed
            .stored_bytes()
            .assured("a listed checkpoint's stored size reads"),
        expected.stored_bytes()
    );
}

/// Asserts that a listed checkpoint is `expected` and that every reader the listing offers
/// returns exactly its payload at its revision: the aligned copy, the whole entry, and the bounded
/// reader opened with and without its revision.
fn assert_listed(listed: &ListedCheckpoint, expected: &GeneratedCheckpoint) {
    assert_listed_placement(listed, expected);

    let aligned = listed
        .read_aligned(|| Ok(()))
        .assured("a listed checkpoint reads into one aligned allocation");
    assert_eq!(aligned.lsm, expected.lsm);
    assert_eq!(aligned.payload.as_slice(), expected.payload.as_slice());

    let entry = listed
        .read_entry()
        .assured("a listed checkpoint reads whole");
    assert_eq!(
        (entry.lineage, entry.lsm),
        (
            expected.placement.checkpoint_lineage.current(),
            expected.lsm
        )
    );
    assert_eq!(entry.payload, expected.payload);

    let (revision, mut reader) = listed
        .open_with_revision()
        .assured("a listed checkpoint opens with its revision");
    assert_eq!(revision, expected.lsm);
    assert_eq!(reader.remaining(), expected.length());
    let mut read = Vec::new();
    reader
        .read_to_end(&mut read)
        .assured("a listed checkpoint reads to its end");
    assert_eq!(read, expected.payload);

    let mut reader = listed.open().assured("a listed checkpoint opens");
    let mut read = Vec::new();
    reader
        .read_to_end(&mut read)
        .assured("a listed checkpoint reads to its end");
    assert_eq!(read, expected.payload);
}

/// The revision-index keys `store` holds for the placement stored under `placement_key`.
fn stored_revision_index(store: &RuntimeStateStore, placement_key: &[u8]) -> Vec<Vec<u8>> {
    let mut prefix = placement_key.to_vec();
    prefix.push(0);
    store
        .lsm_index
        .prefix(&prefix)
        .map(|entry| entry.key().assured("the revision key reads").to_vec())
        .collect()
}

/// `store` selects `payload` at `revision` for `placement` and keeps that revision's index entry
/// and no other.
fn assert_current_checkpoint(
    store: &RuntimeStateStore,
    placement: &RuntimeStatePlacement,
    revision: u64,
    payload: &[u8],
) {
    let placement_key = StateNamespace::Initial
        .key(placement)
        .assured("the placement key is bounded");
    assert_eq!(
        stored_revision_index(store, &placement_key),
        vec![generation::revision_index_key(
            &placement_key,
            nervix_models::CheckpointRevision::new(
                placement.checkpoint_lineage.current(),
                revision,
            ),
        )]
    );
    let latest = store
        .latest_snapshot(placement)
        .assured("the current checkpoint reads")
        .assured("the checkpoint exists");
    assert_eq!(latest.lsm, revision);
    assert_eq!(latest.payload, payload);
}

/// Inline and segmented checkpoints that replace one another, a checkpoint written again at the
/// current revision and a replica install each leave the placement exactly the index entry of its
/// selected revision, also after the database reopens.
#[test]
fn replacing_checkpoints_keeps_only_the_current_revision_index() {
    let directory = tempfile::tempdir().assured("the state directory opens");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: DomainName::parse("orders").assured("domain parses"),
        state: RuntimeState::WasmProcessor {
            schema: SchemaFingerprint::from_digest([7; 32]),
            generation: WasmStateGeneration::FIRST,
        },
        kind: ModelKind::WasmProcessor,
        identifier: ModelName::parse("filter").assured("processor name parses"),
        unit: Unit::SINGLE,
        branch_key: None,
    };

    let store = open_store(directory.path());
    for revision in 1..=6 {
        let payload = format!("checkpoint-{revision}").into_bytes();
        if revision % 3 == 0 {
            store
                .checkpoint_stream_writer()
                .publish_checkpoint_stream(
                    &placement,
                    CheckpointMetadata {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: revision,
                        length: u64::try_from(payload.len()).assured("fixture length fits"),
                        digest: *blake3::hash(&payload).as_bytes(),
                    },
                    Cursor::new(&payload),
                    || Ok(()),
                )
                .assured("a segmented checkpoint publishes");
        } else {
            store
                .publish_sealed_snapshot(&placement, revision, &payload)
                .assured("an inline checkpoint publishes");
        }
        assert_current_checkpoint(&store, &placement, revision, &payload);
    }

    store
        .persist_latest_snapshot(&placement, 6, b"rewritten-6")
        .assured("a checkpoint at the current revision replaces the current one");
    assert_current_checkpoint(&store, &placement, 6, b"rewritten-6");

    let writer = store.latest_snapshot_writer();
    let installed = writer
        .install_replica_if_newer(
            &placement,
            PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 7,
                payload: b"replica-7".to_vec(),
            },
        )
        .assured("a newer replica checkpoint installs");
    assert!(
        installed.is_some(),
        "the newer replica checkpoint installed"
    );
    assert_current_checkpoint(&store, &placement, 7, b"replica-7");
    let repeated = writer
        .install_replica_if_newer(
            &placement,
            PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 7,
                payload: b"replica-7-again".to_vec(),
            },
        )
        .assured("a replica checkpoint that is not newer is compared");
    assert!(
        repeated.is_none(),
        "a replica checkpoint that is not newer installs nothing"
    );
    assert_current_checkpoint(&store, &placement, 7, b"replica-7");

    drop(writer);
    drop(store);
    let reopened = open_store(directory.path());
    assert_current_checkpoint(&reopened, &placement, 7, b"replica-7");
}

/// Checkpoints of up to three placements of one domain, stored whole, from a buffer their readers
/// share, as chunked streams or in a published restore generation, at, beside and between the chunk
/// boundaries, read back byte for byte at their revisions through the latest-snapshot read and the
/// streaming reader. A backup cut of the domain lists exactly them in key order, ignoring a later
/// unpublished generation and another domain, and each listed checkpoint reports its stored size
/// and reads back whole through its aligned, entry and streaming readers, before and after the
/// database reopens. A purge of the domain then announces every chunk set it left, so reclaiming
/// those alone leaves nothing of the domain in its active namespace.
#[test]
fn bolero_runtime_state_checkpoints_read_back_from_the_store() {
    let runtime = storage_runtime();
    bolero::check!()
        .with_iterations(64)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let case = GeneratedDomain::generated(&mut arbitrary);
            let directory = tempfile::tempdir()
                .assured("the test host provides a writable temporary directory");
            {
                let store = open_store(directory.path());
                case.store(&store, &runtime);
                case.store_unlisted(&store, &mut arbitrary);
                case.assert_reads_back(&store);
            }
            let store = open_store(directory.path());
            case.assert_reads_back(&store);
            case.assert_purge_leaves_nothing(&store);
        });
}

/// A small reference model of publication, owner persistence, replica catch-up and restart. The
/// owner writes a captured copy or, as it does with a guest's save, the shared publication itself.
/// A restarted owner may reuse a local number; only its later committed history makes that copy
/// newer. A former owner's last save loses to a copy of a later history, and the store says so.
/// Reopening both stores checks the same selection survives a process restart.
#[test]
fn bolero_checkpoint_owner_history_survives_publish_persist_crash_restore_and_catch_up() {
    /// Persists `copy` in the owner's store, which keeps a later revision instead of it and says
    /// so, as the model in `persisted` does.
    fn persist_on_owner(
        store: Option<&RuntimeStateStore>,
        placement: &RuntimeStatePlacement,
        copy: &PersistedRuntimeStateEntry,
        persisted: &mut Option<PersistedRuntimeStateEntry>,
    ) {
        let written = store
            .assured("the owner store is open")
            .persist_captured_snapshot(placement, copy)
            .assured("the owner persists its captured publication");
        let model_writes = persisted
            .as_ref()
            .is_none_or(|previous| copy.revision() >= previous.revision());
        assert_eq!(written, model_writes);
        if model_writes {
            *persisted = Some(copy.clone());
        }
    }

    let runtime = storage_runtime();
    bolero::check!()
        .with_iterations(32)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let owner_dir = tempfile::tempdir().assured("the owner has a temporary database");
            let replica_dir = tempfile::tempdir().assured("the replica has a temporary database");
            let mut owner_store = Some(open_store(owner_dir.path()));
            let mut replica_store = Some(open_store(replica_dir.path()));
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let placement = generated_placement(&mut arbitrary);
            let mut lineage = CheckpointLineage::new(1);
            placement.checkpoint_lineage.store(lineage);
            let mut published = None::<PersistedRuntimeStateEntry>;
            let mut owner_persisted = None::<PersistedRuntimeStateEntry>;
            let mut replica_persisted = None::<PersistedRuntimeStateEntry>;
            let mut late_former = None::<PersistedRuntimeStateEntry>;

            for (step_number, step) in bytes.as_chunks::<2>().0.iter().enumerate() {
                match step[0] % 7 {
                    0 => {
                        let lsm = published.as_ref().map_or(1, |copy| copy.lsm + 1);
                        published = Some(PersistedRuntimeStateEntry {
                            lineage,
                            lsm,
                            payload: vec![
                                step[1],
                                u8::try_from(step_number)
                                    .assured("at most 32 generated steps fit in u8"),
                            ],
                        });
                    }
                    1 => {
                        if let Some(copy) = published.as_ref() {
                            if step[1] % 2 == 0 {
                                persist_on_owner(
                                    owner_store.as_ref(),
                                    &placement,
                                    copy,
                                    &mut owner_persisted,
                                );
                            } else {
                                let written = runtime
                                    .block_on(
                                        owner_store
                                            .as_ref()
                                            .assured("the owner store is open")
                                            .persist_shared_snapshot(
                                                &placement,
                                                copy.revision(),
                                                copy.payload.clone(),
                                            ),
                                    )
                                    .assured("the owner persists its shared publication");
                                let model_writes = owner_persisted
                                    .as_ref()
                                    .is_none_or(|previous| copy.revision() >= previous.revision());
                                assert_eq!(written, model_writes);
                                if model_writes {
                                    owner_persisted = Some(copy.clone());
                                }
                            }
                        }
                    }
                    2 => {
                        if let Some(copy) = published.as_ref() {
                            let writer = replica_store
                                .as_ref()
                                .assured("the replica store is open")
                                .latest_snapshot_writer();
                            let installed = writer
                                .install_replica_if_newer(&placement, copy.clone())
                                .assured("the replica compares the complete revision");
                            writer
                                .persist(PersistMode::SyncAll)
                                .assured("the replica makes the selected copy durable");
                            let model_installs = replica_persisted
                                .as_ref()
                                .is_none_or(|previous| copy.revision() > previous.revision());
                            assert_eq!(installed.is_some(), model_installs);
                            if model_installs {
                                replica_persisted = Some(copy.clone());
                            }
                        }
                    }
                    3 => {
                        late_former = published.clone();
                        lineage = CheckpointLineage::new(lineage.raft_index() + 1);
                        placement.checkpoint_lineage.store(lineage);
                        published =
                            owner_persisted
                                .as_ref()
                                .map(|stored| PersistedRuntimeStateEntry {
                                    lineage,
                                    lsm: stored.lsm,
                                    payload: stored.payload.clone(),
                                });
                    }
                    4 => {
                        drop(owner_store.take());
                        drop(replica_store.take());
                        owner_store = Some(open_store(owner_dir.path()));
                        replica_store = Some(open_store(replica_dir.path()));
                    }
                    5 => {
                        if let Some(copy) = late_former.as_ref() {
                            persist_on_owner(
                                owner_store.as_ref(),
                                &placement,
                                copy,
                                &mut owner_persisted,
                            );
                            let installed = replica_store
                                .as_ref()
                                .assured("the replica store is open")
                                .latest_snapshot_writer()
                                .install_replica_if_newer(&placement, copy.clone())
                                .assured("a late former-owner copy is compared");
                            let model_installs = replica_persisted
                                .as_ref()
                                .is_none_or(|previous| copy.revision() > previous.revision());
                            assert_eq!(installed.is_some(), model_installs);
                            if model_installs {
                                replica_persisted = Some(copy.clone());
                            }
                        }
                    }
                    _ => {
                        // A promoted replica retains its bytes but starts a new committed line.
                        lineage = CheckpointLineage::new(lineage.raft_index() + 1);
                        placement.checkpoint_lineage.store(lineage);
                        published =
                            replica_persisted
                                .as_ref()
                                .map(|stored| PersistedRuntimeStateEntry {
                                    lineage,
                                    lsm: stored.lsm,
                                    payload: stored.payload.clone(),
                                });
                    }
                }
                assert_eq!(
                    owner_store
                        .as_ref()
                        .assured("the owner store is open")
                        .latest_snapshot(&placement)
                        .assured("the owner checkpoint reads"),
                    owner_persisted,
                );
                assert_eq!(
                    replica_store
                        .as_ref()
                        .assured("the replica store is open")
                        .latest_snapshot(&placement)
                        .assured("the replica checkpoint reads"),
                    replica_persisted,
                );
            }
        });
}
