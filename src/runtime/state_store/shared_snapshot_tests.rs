use nervix_models::{DomainName, ModelKind, ModelName, SchemaFingerprint, SettingDefinition as _};
use nervix_primitives::sync::atomic::AtomicBool;

use super::*;
use crate::runtime::RestoreStagingMaxBytes;

/// A buffer other readers share, which tells when the write let go of it.
struct SharedPayload {
    bytes: StdArc<Vec<u8>>,
    released: StdArc<AtomicBool>,
}

impl AsRef<[u8]> for SharedPayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for SharedPayload {
    fn drop(&mut self) {
        self.released.store(true, Ordering::SeqCst);
    }
}

fn store(path: &std::path::Path, executor: Executor) -> Arc<RuntimeStateStore> {
    let database = Database::builder(path)
        .open()
        .assured("the state database opens");
    Arc::new(
        RuntimeStateStore::from_database(
            database,
            executor,
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("the state store opens"),
    )
}

fn placement() -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: CheckpointLineage::new(0).into(),
        domain: DomainName::parse("testing").assured("the domain name is valid"),
        state: RuntimeState::WasmProcessor {
            schema: SchemaFingerprint::from_digest([5; 32]),
            generation: WasmStateGeneration::FIRST,
        },
        kind: ModelKind::WasmProcessor,
        identifier: ModelName::parse("counter").assured("the model name is valid"),
        unit: Unit::SINGLE,
        branch_key: None,
    }
}

fn revision(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(0), lsm)
}

/// `length` bytes that differ from chunk to chunk.
fn payload(length: usize) -> Vec<u8> {
    (0..length)
        .map(|index| u8::try_from(index % 251).assured("a residue fits a byte"))
        .collect()
}

fn stored(store: &RuntimeStateStore) -> Option<PersistedRuntimeStateEntry> {
    store
        .latest_snapshot(&placement())
        .assured("the stored checkpoint reads")
}

fn chunk_keys(store: &RuntimeStateStore) -> usize {
    store
        .checkpoint_chunks
        .len()
        .assured("the chunk count reads")
}

/// A payload is stored exactly at every size around the inline and the chunked form, and replaces
/// the chunks of the one before it.
#[nervix_primitives::test]
async fn a_shared_payload_is_stored_exactly_at_every_size() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(directory.path(), Executor::default());
    let mut lsm = 0;
    for length in [
        0,
        1,
        RESTORE_STATE_CHUNK_BYTES,
        RESTORE_STATE_CHUNK_BYTES + 1,
        3 * RESTORE_STATE_CHUNK_BYTES + 17,
        4 * RESTORE_STATE_CHUNK_BYTES,
        9,
    ] {
        lsm += 1;
        let bytes = StdArc::new(payload(length));
        let released = StdArc::new(AtomicBool::new(false));
        assert!(
            store
                .persist_shared_snapshot(
                    &placement(),
                    revision(lsm),
                    SharedPayload {
                        bytes: bytes.clone(),
                        released: released.clone(),
                    },
                )
                .await
                .assured("the payload is written")
        );
        assert!(
            released.load(Ordering::SeqCst),
            "a finished write keeps nothing of the payload"
        );
        assert_eq!(
            stored(&store),
            Some(PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(0),
                lsm,
                payload: bytes.to_vec(),
            })
        );
        let expected = if length <= RESTORE_STATE_CHUNK_BYTES {
            0
        } else {
            length.div_ceil(RESTORE_STATE_CHUNK_BYTES)
        };
        assert_eq!(chunk_keys(&store), expected);
    }
}

/// A payload larger than all the bulk memory of its node is written: the write takes a fixed
/// allowance, because it never holds a second copy of the payload.
#[nervix_primitives::test]
async fn a_payload_larger_than_bulk_memory_is_written() {
    let mut config = nervix_execution::ExecutionConfig::default();
    config.budgets.bulk = ubyte::ByteUnit::Mebibyte(3);
    config.limits.snapshot_section_bytes = ubyte::ByteUnit::Kibibyte(64);
    config.limits.bulk_chunk_bytes = ubyte::ByteUnit::Kibibyte(16);
    let executor = Executor::new(config).assured("the small bulk budget is valid");
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(directory.path(), executor.clone());
    let bytes = payload(8 * 1024 * 1024 + 3);

    assert!(
        store
            .persist_shared_snapshot(&placement(), revision(1), bytes.clone())
            .await
            .assured("a payload above the bulk budget is written")
    );

    assert_eq!(stored(&store).map(|snapshot| snapshot.payload), Some(bytes));
    assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
}

/// A write of an older payload that runs after a newer one changes nothing, in either form.
#[nervix_primitives::test]
async fn an_older_payload_never_replaces_a_newer_checkpoint() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(directory.path(), Executor::default());
    let newest = payload(2 * RESTORE_STATE_CHUNK_BYTES + 5);
    assert!(
        store
            .persist_shared_snapshot(&placement(), revision(7), newest.clone())
            .await
            .assured("the newest payload is written")
    );

    for older in [payload(3), payload(3 * RESTORE_STATE_CHUNK_BYTES)] {
        assert!(
            !store
                .persist_shared_snapshot(&placement(), revision(6), older)
                .await
                .assured("an older payload is refused without a failure")
        );
    }

    assert_eq!(
        stored(&store),
        Some(PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm: 7,
            payload: newest,
        })
    );
    assert_eq!(chunk_keys(&store), 3);
}

/// A write of state the schedule ended stores nothing, whichever form its payload takes, and the
/// checkpoint before it stays for the purge that ends the state's lifetime to remove.
#[nervix_primitives::test]
async fn a_payload_nothing_restores_any_more_is_not_written() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(directory.path(), Executor::default());
    let ended = payload(RESTORE_STATE_CHUNK_BYTES + 1);
    assert!(
        store
            .persist_shared_snapshot(&placement(), revision(1), ended.clone())
            .await
            .assured("the state is current as this payload is written")
    );

    for late in [payload(3), payload(2 * RESTORE_STATE_CHUNK_BYTES)] {
        assert!(
            !store
                .persist_shared_snapshot_while(&placement(), revision(2), late, || false)
                .await
                .assured("a payload that comes too late is refused without a failure")
        );
    }

    assert_eq!(stored(&store).map(|snapshot| snapshot.payload), Some(ended));
    let released = store.staging_signals().take().released;
    store
        .reclaim_released_copies(&released, || Ok(()))
        .assured("the maintenance runs");
    assert_eq!(
        chunk_keys(&store),
        2,
        "the refused payload leaves no chunk of its own"
    );
}

/// A write cut short between two chunks keeps the checkpoint before it, and the maintenance takes
/// back exactly the chunks it left.
#[nervix_primitives::test]
async fn a_write_cut_short_leaves_the_previous_checkpoint_and_no_chunks() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(directory.path(), Executor::default());
    let previous = payload(RESTORE_STATE_CHUNK_BYTES + 1);
    assert!(
        store
            .persist_shared_snapshot(&placement(), revision(1), previous.clone())
            .await
            .assured("the previous payload is written")
    );
    let next = payload(4 * RESTORE_STATE_CHUNK_BYTES);

    // Four checks precede the hash of a chunk and one the whole write, so the check before the
    // third chunk's write is the eighth.
    let mut checks = 0;
    let cut = store
        .latest_snapshot_writer()
        .write_shared_snapshot(&placement(), revision(2), &next, &|| true, &mut || {
            checks += 1;
            if checks == 8 {
                return Err(Report::new(RuntimePersistenceError::Cancelled));
            }
            Ok(())
        })
        .expect_err("the write is cut short");
    assert!(matches!(
        cut.current_context(),
        RuntimePersistenceError::Cancelled
    ));
    assert_eq!(
        stored(&store).map(|snapshot| snapshot.payload),
        Some(previous)
    );
    assert_eq!(chunk_keys(&store), 4, "two chunks of the cut write remain");

    let released = store.staging_signals().take().released;
    store
        .reclaim_released_copies(&released, || Ok(()))
        .assured("the maintenance runs");
    assert_eq!(
        chunk_keys(&store),
        2,
        "only the stored checkpoint's chunks remain"
    );
}

/// Writing the checkpoint the store already holds once more, cut short or not, leaves it whole.
#[nervix_primitives::test]
async fn writing_the_stored_checkpoint_again_never_damages_it() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(directory.path(), Executor::default());
    let bytes = payload(3 * RESTORE_STATE_CHUNK_BYTES);
    for _ in 0..2 {
        assert!(
            store
                .persist_shared_snapshot(&placement(), revision(4), bytes.clone())
                .await
                .assured("the payload is written")
        );
    }
    let mut checks = 0;
    let cut = store
        .latest_snapshot_writer()
        .write_shared_snapshot(&placement(), revision(4), &bytes, &|| true, &mut || {
            checks += 1;
            if checks == 6 {
                return Err(Report::new(RuntimePersistenceError::Cancelled));
            }
            Ok(())
        })
        .expect_err("the write is cut short");
    assert!(matches!(
        cut.current_context(),
        RuntimePersistenceError::Cancelled
    ));

    let released = store.staging_signals().take().released;
    store
        .reclaim_released_copies(&released, || Ok(()))
        .assured("the maintenance runs");
    assert_eq!(stored(&store).map(|snapshot| snapshot.payload), Some(bytes));
    assert_eq!(chunk_keys(&store), 3);
}
