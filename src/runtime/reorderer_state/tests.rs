//! How a reorderer branch's copy is saved and opened again.
//!
//! Layer: harness.
//! - **Owns.** The form a copy is saved in at the edges of a snapshot section and of the bulk
//!   class, the staging room its file waits for, saving before another node reads, and what an
//!   ended branch leaves.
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
    store: RuntimeStateStore,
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
            store,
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
        let copy = ReordererCopy::with_room(
            newest.value.as_ref(),
            newest.revision,
            &self.executor,
            &self.staging,
        )
        .await
        .assured("the branch's rows encode");
        let form = match &copy {
            ReordererCopy::Resident { .. } => SavedForm::InMemory,
            ReordererCopy::Sealed(_) => SavedForm::InOneFile,
        };
        (form, copy.into_bytes())
    }

    async fn save_newest(&self) -> CheckpointRevision {
        self.state
            .store_newest(&self.store, &self.executor, &self.staging)
            .await
            .assured("the newest generation saves")
    }

    /// Saves the newest generation as the request of another node does.
    async fn save_newest_now(&self) -> CheckpointRevision {
        self.state
            .store_newest_now(&self.store, &self.executor, &self.staging)
            .await
            .assured("a full staging area is no failure")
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
    InOneFile,
}

/// A branch whose rows fit one snapshot section is saved in memory. One that holds more is sealed
/// into one file, whether its rows arrived one at a time or in a batch that alone takes several
/// sections, and either copy restores every row.
#[nervix_primitives::test]
async fn rows_beyond_one_section_are_saved_in_one_file_however_they_arrived() {
    let fixture = HeldRowsFixture::sequence();
    for (rows, one_batch, form) in [
        (2, false, SavedForm::InMemory),
        (2, true, SavedForm::InMemory),
        (300, false, SavedForm::InOneFile),
        (300, true, SavedForm::InOneFile),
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

/// A branch can hold more than the bulk class of its node: its copy is sealed one portion at a
/// time, so no step ever needs the whole of it, and the store then holds every byte.
#[nervix_primitives::test]
async fn a_branch_larger_than_its_nodes_bulk_memory_is_saved() {
    let bulk = 2 * 1024 * 1024;
    let executor = Executor::new(nervix_execution::ExecutionConfig {
        budgets: nervix_execution::MemoryBudgets {
            bulk: ByteUnit::Byte(bulk),
            ..nervix_execution::MemoryBudgets::default()
        },
        limits: nervix_execution::OperationLimits {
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
    assert_eq!(form, SavedForm::InOneFile);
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
    assert_eq!(branch.executor.snapshot().bulk_memory.reserved_bytes, 0);
}

/// A copy too large for memory takes the room of one file, however many portions it has: an area
/// exactly that large holds it. While another file has some of that room, the save writes nothing
/// and names the room to wait for, which is then enough.
#[nervix_primitives::test]
async fn a_large_copy_waits_for_the_room_of_one_file_and_takes_it_once() {
    let fixture = HeldRowsFixture::sequence();
    let shape = HeldShape {
        rows: 6_000,
        note_bytes: 400,
        one_batch: true,
    };
    let sized = SavedBranch::new(executor_with(64 * 1024, 16 * 1024));
    let held = sized.hold(&fixture, shape);
    let portions =
        HeldPortion::of(&held, &sized.executor).assured("the batch agrees with its order");
    assert!(portions.len() > 1, "the copy takes several portions");
    let bound = PlannedCopy::of(&held, 1, portions, &sized.executor)
        .await
        .assured("the copy is laid out")
        .bound();

    let branch = SavedBranch::within(
        executor_with(64 * 1024, 16 * 1024),
        SnapshotStagingLimits {
            staging_bytes: bound,
        },
    );
    branch.hold(&fixture, shape);
    let other = branch
        .staging
        .reserve(1)
        .await
        .assured("an empty area has room for one file");
    let short = branch
        .state
        .persist_published(&branch.store, &branch.executor, &branch.staging, None)
        .await
        .assured("a full staging area is no failure");
    let StagingAttempt::Short { needed } = short else {
        panic!("a save beside another file found room for {bound} bytes");
    };
    assert_eq!(needed, bound, "the copy needs one file");
    assert!(
        branch.state.generations.holds_unsaved_publication(),
        "nothing was saved"
    );

    drop(other);
    let room = branch
        .staging
        .reserve(needed)
        .await
        .assured("the area is as large as the copy needs");
    let saved = branch
        .state
        .persist_published(&branch.store, &branch.executor, &branch.staging, Some(room))
        .await
        .assured("the copy saves in the room it waited for");
    assert!(matches!(saved, StagingAttempt::Finished(Some(1))));
    let stored = branch
        .stored_rows(&fixture)
        .await
        .assured("the stored branch had not ended");
    assert_same_rows(&stored, &held);
    assert!(
        branch
            .staging
            .reserve_now(bound)
            .assured("the area is as large as the copy needs")
            .is_some(),
        "a saved copy leaves the whole area to others"
    );
}

/// Another node's request never waits for staging room: it is answered with the copy saved last,
/// and the branch's snapshot task is asked to save the newest rows ahead of its interval.
#[nervix_primitives::test]
async fn another_nodes_request_takes_the_copy_saved_last_while_the_area_is_full() {
    let fixture = HeldRowsFixture::sequence();
    let branch = SavedBranch::within(
        executor_with(8192, 1024),
        SnapshotStagingLimits {
            staging_bytes: 1024 * 1024,
        },
    );
    let few = HeldShape {
        rows: 2,
        note_bytes: 100,
        one_batch: false,
    };
    let many = HeldShape { rows: 300, ..few };
    let first = branch.hold(&fixture, few);
    let saved = branch.save_newest().await;
    let other = branch
        .staging
        .reserve(1)
        .await
        .assured("an empty area has room for one file");

    let newest = branch.hold(&fixture, many);
    let answered = branch.save_newest_now().await;
    assert_eq!(answered, saved, "the copy saved last answers the request");
    assert!(branch.state.generations.is_persistence_wanted());
    let stored = branch
        .stored_rows(&fixture)
        .await
        .assured("the stored branch had not ended");
    assert_same_rows(&stored, &first);

    drop(other);
    let answered = branch.save_newest_now().await;
    assert_eq!(answered.lsm, 2, "an area with room saves the newest rows");
    assert!(
        !branch.state.generations.is_persistence_wanted(),
        "nothing is left to save ahead of the interval"
    );
    let stored = branch
        .stored_rows(&fixture)
        .await
        .assured("the stored branch had not ended");
    assert_same_rows(&stored, &newest);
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
