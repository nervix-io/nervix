//! How a reorderer branch's copy is saved and opened again.
//!
//! Layer: harness.
//! - **Owns.** The form a copy is saved in at the edges of a snapshot section, of the bulk class
//!   and of the staging area, saving before another node reads, and what an ended branch leaves.
//! - **Depends on.** The replicated state of held rows, a state store in a temporary directory and
//!   numbered held rows.
//! - **Must not know.** When a branch publishes, or which node reads a copy.

use fjall::Database;
use meticulous::ResultExt as _;
use nervix_models::{CheckpointLineage, ModelKind, SchemaFingerprint, SettingDefinition as _};
use ubyte::ByteUnit;

use super::{
    fixture::{HeldBatch, HeldRowsFixture, assert_same_rows, executor_with, staging_within},
    *,
};
use crate::runtime::{
    RestoreStagingMaxBytes, RuntimeState, SnapshotStagingLimits, domain, named, string_branch_key,
};

const LIFETIME: u64 = 41;

/// One reorderer branch's state on a node of its own.
struct SavedBranch {
    executor: Executor,
    staging: SnapshotStaging,
    store: Arc<RuntimeStateStore>,
    state: ReplicatedReordererState,
    _directories: [tempfile::TempDir; 2],
}

impl SavedBranch {
    fn new(executor: Executor) -> Self {
        Self::within(executor, SnapshotStagingLimits::default())
    }

    /// A branch on a node whose staging area is as large as `limits` say.
    fn within(executor: Executor, limits: SnapshotStagingLimits) -> Self {
        let (staging_directory, staging) = staging_within(&executor, limits);
        let directory = tempfile::tempdir().assured("the store's directory opens");
        let database = Database::builder(directory.path())
            .open()
            .assured("the store's database opens");
        let store = RuntimeStateStore::from_database(
            database,
            executor.clone(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("an empty database opens as a state store");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::Reorderer {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Reorderer,
            identifier: named("by_time"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: string_branch_key("tenant", "acme"),
        };
        let state = ReplicatedReordererState::from_generations(
            placement,
            PublishedGenerations::restored(0, None),
        );
        Self {
            executor,
            staging,
            store: Arc::new(store),
            state,
            _directories: [staging_directory, directory],
        }
    }

    /// Publishes that the branch holds `rows` rows with notes of `note_bytes`, taken in one batch
    /// each, or all in one.
    fn hold(&self, fixture: &HeldRowsFixture, shape: HeldShape) -> ReordererGeneration {
        let mut batches: Vec<HeldBatch> = Vec::new();
        for arrival in 0..shape.rows {
            // Later rows order first, so a copy that lost the arrival order would show.
            let sequence = shape
                .rows
                .checked_sub(arrival)
                .assured("an arrival is below the row count");
            let row = HeldRowsFixture::numbered_row(sequence, arrival, shape.note_bytes);
            match batches.last_mut() {
                Some(batch) if shape.one_batch => batch.rows.push(row),
                Some(_) | None => batches.push(HeldBatch {
                    received_at: Timestamp::from_unix_nanos(
                        i64::try_from(arrival).assured("a test numbers few rows"),
                    ),
                    rows: vec![row],
                }),
            }
        }
        let route = HeldRoute {
            relay: named("ordered"),
            batches: batches.len(),
            rows: shape.rows,
            flush_at: Some(Timestamp::from_unix_nanos(1_000)),
        };
        let generation = fixture.generation(LIFETIME, shape.rows, batches, vec![route]);
        self.state.publish(Some(generation.clone()));
        generation
    }

    /// The form the newest generation is saved in, and its bytes.
    async fn encoded(&self) -> (SavedForm, Vec<u8>) {
        let newest = self.state.generations.load();
        let copy = ReordererCopy::of(newest.value.as_ref(), newest.revision, &self.executor)
            .await
            .assured("the branch's rows encode");
        let form = match &copy {
            ReordererCopy::Resident { .. } => SavedForm::InMemory,
            ReordererCopy::LaidOut(_) => SavedForm::PartByPart,
        };
        (form, copy.into_bytes(&self.executor).await)
    }

    async fn save_newest(&self) -> CheckpointRevision {
        self.state
            .store_newest(&self.store, &self.executor, &self.staging)
            .await
            .assured("the newest generation saves")
    }

    /// The rows the store's newest copy restores.
    async fn stored_rows(&self, fixture: &HeldRowsFixture) -> Option<ReordererGeneration> {
        let stored = self
            .store
            .latest_snapshot(&self.state.placement)
            .assured("the store reads")
            .assured("a copy was saved");
        restore::open(
            &stored.payload,
            stored.lsm,
            &fixture.schemas,
            &self.executor,
        )
        .await
        .assured("a saved copy opens")
    }
}

#[derive(Debug, Clone, Copy)]
struct HeldShape {
    rows: u64,
    note_bytes: usize,
    one_batch: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SavedForm {
    InMemory,
    PartByPart,
}

/// A branch whose rows fit one snapshot section is saved in memory. One that holds more is written
/// part by part, whether its rows arrived one at a time or in a batch that alone takes several
/// sections, and either copy restores every row.
#[nervix_primitives::test]
async fn rows_beyond_one_section_are_saved_part_by_part_however_they_arrived() {
    let fixture = HeldRowsFixture::sequence();
    for (rows, one_batch, form) in [
        (2, false, SavedForm::InMemory),
        (2, true, SavedForm::InMemory),
        (300, false, SavedForm::PartByPart),
        (300, true, SavedForm::PartByPart),
    ] {
        nervix_primitives::task::consume_budget().await;
        let branch = SavedBranch::new(executor_with(8192, 1024));
        let shape = HeldShape {
            rows,
            note_bytes: 100,
            one_batch,
        };
        let held = branch.hold(&fixture, shape);
        let (encoded_form, payload) = branch.encoded().await;
        assert_eq!(encoded_form, form, "{shape:?}");
        let restored = restore::open(&payload, 1, &fixture.schemas, &branch.executor)
            .await
            .assured("the copy opens")
            .assured("the branch had not ended");
        assert_same_rows(&restored, &held);

        let revision = branch.save_newest().await;
        assert_eq!(revision.lsm, 1);
        let stored = branch
            .stored_rows(&fixture)
            .await
            .assured("the stored branch had not ended");
        assert_same_rows(&stored, &held);
    }
}

/// A batch larger than a section divides into parts of equal rows, which name every row once and
/// in order.
#[nervix_primitives::test]
async fn a_batch_larger_than_a_section_divides_into_parts_of_its_rows() {
    let fixture = HeldRowsFixture::sequence();
    let branch = SavedBranch::new(executor_with(8192, 1024));
    let held = branch.hold(
        &fixture,
        HeldShape {
            rows: 300,
            note_bytes: 100,
            one_batch: true,
        },
    );
    let portions =
        HeldPortion::of(&held, &branch.executor).assured("the batch agrees with its order");
    assert!(portions.len() > 1, "one batch takes several sections");
    let mut next_arrival = 0;
    for portion in portions {
        nervix_primitives::task::consume_budget().await;
        assert!(portion.row_count() > 0, "no part is empty");
        let laid_out = portion
            .lay_out(&held, 1, &branch.executor)
            .await
            .assured("one part's columns are admitted");
        for record in laid_out.order.records() {
            let arrival = record
                .row
                .value(ARRIVAL_SEQUENCE_COLUMN)
                .assured("the order names each arrival");
            assert_eq!(
                arrival,
                Some(crate::runtime_schema::RuntimeValue::U64(next_arrival))
            );
            next_arrival += 1;
        }
    }
    assert_eq!(next_arrival, 300);
}

/// A branch can hold more than the bulk class of its node: its copy is written one portion at a
/// time, so no step ever needs the whole of it, and the store then holds every byte.
#[nervix_primitives::test]
async fn a_branch_larger_than_its_nodes_bulk_memory_is_saved() {
    let bulk = 2 * 1024 * 1024;
    let executor = Executor::new(nervix_execution::ExecutionConfig {
        data: nervix_execution::DataLimits {
            data: ubyte::ByteUnit::Byte((ByteUnit::Byte(bulk)).as_u64() / 2),
            quiesce_extra: ubyte::ByteUnit::Byte((ByteUnit::Byte(bulk)).as_u64().div_ceil(2)),
            ..nervix_execution::ExecutionConfig::default().data
        },
        limits: nervix_execution::OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(1),
            snapshot_section_bytes: ByteUnit::Kibibyte(64),
            snapshot_record_bytes: ByteUnit::Kibibyte(16),
            snapshot_header_bytes: ByteUnit::Kibibyte(16),
            bulk_chunk_bytes: ByteUnit::Kibibyte(16),
            ..nervix_execution::OperationLimits::default()
        },
        ..nervix_execution::ExecutionConfig::default()
    })
    .assured("a small bulk budget above two sections is valid");
    let fixture = HeldRowsFixture::sequence();
    let branch = SavedBranch::new(executor);
    branch.hold(
        &fixture,
        HeldShape {
            rows: 12_000,
            note_bytes: 200,
            one_batch: true,
        },
    );
    let (form, payload) = branch.encoded().await;
    assert_eq!(form, SavedForm::PartByPart);
    let length: u64 = payload.len().arch_into();
    assert!(length > bulk, "the copy takes {length} of {bulk} bytes");

    let revision = branch.save_newest().await;
    let selected = branch
        .store
        .selected_copy(&branch.state.placement)
        .assured("the store reads")
        .assured("the copy was saved");
    assert_eq!(selected.metadata.revision(), revision);
    assert_eq!(selected.metadata.length, length);
    assert_eq!(branch.executor.data_memory().total_bytes, 0);
}

/// A copy too large for memory is saved while other files fill the staging area, both by the
/// branch's periodic save and before another node reads it. Neither waits for one of those files,
/// and the store then holds every row.
#[nervix_primitives::test]
async fn a_large_copy_is_saved_while_the_staging_area_is_full() {
    let fixture = HeldRowsFixture::sequence();
    let branch = SavedBranch::within(
        executor_with(8192, 1024),
        SnapshotStagingLimits {
            staging_bytes: 1024 * 1024,
        },
    );
    let other = branch
        .staging
        .stage(1)
        .await
        .assured("an empty area has room for one file");
    let one_at_a_time = HeldShape {
        rows: 300,
        note_bytes: 100,
        one_batch: false,
    };
    let held = branch.hold(&fixture, one_at_a_time);
    let saved = branch
        .state
        .persist_published(&branch.store, &branch.executor, &branch.staging)
        .await
        .assured("a periodic save needs no room for a file");
    assert_eq!(saved, Some(1));
    assert_eq!(branch.executor.data_memory().total_bytes, 0);
    let stored = branch
        .stored_rows(&fixture)
        .await
        .assured("the stored branch had not ended");
    assert_same_rows(&stored, &held);
    drop(stored);

    let in_one_batch = HeldShape {
        rows: 200,
        one_batch: true,
        ..one_at_a_time
    };
    let held = branch.hold(&fixture, in_one_batch);
    assert_eq!(branch.save_newest().await.lsm, 2);
    assert_eq!(branch.executor.data_memory().total_bytes, 0);
    let stored = branch
        .stored_rows(&fixture)
        .await
        .assured("the stored branch had not ended");
    assert_same_rows(&stored, &held);
    drop(other);
}

/// Another node reads a copy from the store alone, so the newest generation is saved before it is
/// offered, once: a generation the store already holds is not written again.
#[nervix_primitives::test]
async fn the_newest_generation_is_saved_once_before_another_node_reads_it() {
    let fixture = HeldRowsFixture::sequence();
    let branch = SavedBranch::new(Executor::default());
    let shape = HeldShape {
        rows: 3,
        note_bytes: 10,
        one_batch: false,
    };
    branch.hold(&fixture, shape);
    assert_eq!(
        branch
            .store
            .latest_checkpoint_revision(&branch.state.placement)
            .assured("the store reads"),
        None,
        "a publication alone writes nothing"
    );
    let first = branch.save_newest().await;
    assert_eq!(branch.save_newest().await, first);
    assert!(
        !branch.state.generations.holds_unsaved_publication(),
        "the snapshot task has nothing left to write"
    );

    let held = branch.hold(&fixture, HeldShape { rows: 5, ..shape });
    let second = branch.save_newest().await;
    assert_eq!(second.lsm, 2);
    let stored = branch
        .stored_rows(&fixture)
        .await
        .assured("the stored branch had not ended");
    assert_same_rows(&stored, &held);
}

/// The copy a branch leaves as it ends holds nothing, and so does the one an owner starts from when
/// no copy survived.
#[nervix_primitives::test]
async fn an_ended_branch_leaves_a_copy_that_restores_nothing() {
    let fixture = HeldRowsFixture::sequence();
    let branch = SavedBranch::new(Executor::default());
    branch.hold(
        &fixture,
        HeldShape {
            rows: 3,
            note_bytes: 10,
            one_batch: false,
        },
    );
    assert!(branch.state.withdraw_rows(), "the branch held rows");
    assert!(!branch.state.withdraw_rows(), "it says so once");
    branch.save_newest().await;
    assert!(branch.stored_rows(&fixture).await.is_none());

    let empty = ReplicatedReordererState::empty_snapshot(&branch.state.placement, &branch.executor)
        .await
        .assured("an empty copy encodes");
    assert_eq!(empty.lsm, 0);
    let opened = restore::open(&empty.payload, 0, &fixture.schemas, &branch.executor)
        .await
        .assured("an empty copy opens");
    assert!(opened.is_none());
}

/// A copy opens only under the key its rows were ordered by.
#[nervix_primitives::test]
async fn a_copy_of_another_order_key_is_refused() {
    let branch = SavedBranch::new(Executor::default());
    let fixture = HeldRowsFixture::sequence();
    branch.hold(
        &fixture,
        HeldShape {
            rows: 1,
            note_bytes: 10,
            one_batch: false,
        },
    );
    let (_, payload) = branch.encoded().await;
    let other = HeldRowsFixture::scalar();
    let refused = restore::open(&payload, 1, &other.schemas, &branch.executor)
        .await
        .expect_err("the order's columns are another key's");
    assert_eq!(
        *refused.current_context(),
        ReordererSnapshotError::Decode {
            section: ReordererSnapshotSection::Order
        }
    );
}
