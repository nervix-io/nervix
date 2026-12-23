//! What another node receives of the rows a reorderer branch holds.
//!
//! Layer: harness.
//! - **Owns.** A node that keeps one reorderer branch in a store of its own, and what a replica, a
//!   planned move and a forced recovery take from it, also while the node's staging area is full.
//! - **Depends on.** The replicated held rows, the replication routing, a state store in a
//!   temporary directory and numbered held rows.
//! - **Must not know.** How a copy is encoded, or how it crosses the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use fjall::Database;
use nervix_models::{CheckpointRevision, ModelKind, OwnershipStateResetCause, Timestamp};
use nervix_primitives::sync::Arc;

use super::{tests::unchanged_schema_fingerprint, *};
use crate::runtime::{
    published_generation::PublishedGenerations,
    reorderer_state::{
        HeldRoute, ReordererGeneration,
        fixture::{HeldBatch, HeldRowsFixture, assert_same_rows},
    },
};

/// How long a test gives a save that must happen.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a bound that a broken wait passes and a loaded host keeps"
    )
)]
const PROGRESS: Duration = Duration::from_secs(20);

/// A node that keeps the held rows of one branch in its own store.
struct KeepingNode {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
    state: Arc<ReplicatedReordererState>,
    fixture: HeldRowsFixture,
    _directory: tempfile::TempDir,
}

impl KeepingNode {
    /// A node whose branch has published nothing, and whose routing doesn't know the branch.
    fn new() -> Self {
        Self::opened_with(|database| {
            Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
                .assured("an empty database opens as a state store")
        })
    }

    /// The node `open` starts on an empty database.
    fn opened_with(open: impl FnOnce(Database) -> Runtime) -> Self {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let database = Database::builder(directory.path())
            .open()
            .assured("the state database opens");
        let runtime = open(database);
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::Reorderer {
                schema: unchanged_schema_fingerprint(),
            },
            kind: ModelKind::Reorderer,
            identifier: named("by_time"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: string_branch_key("tenant", "acme"),
        };
        let state = Arc::new(ReplicatedReordererState::from_generations(
            placement.clone(),
            PublishedGenerations::restored(0, None),
        ));
        Self {
            runtime,
            placement,
            state,
            fixture: HeldRowsFixture::sequence(),
            _directory: directory,
        }
    }

    /// A node that runs the branch, so its routing leads to what the branch publishes.
    fn running() -> Self {
        Self::new().with_its_branch()
    }

    /// A node that runs the branch and has a staging area of `mebibytes`.
    fn running_within(mebibytes: u64) -> Self {
        Self::opened_with(|database| Runtime::with_staging_area(mebibytes, Some(database)))
            .with_its_branch()
    }

    fn with_its_branch(self) -> Self {
        self.runtime.publish_state_replication_route(
            &self.placement,
            ReplicatedState::Reorderer(Arc::clone(&self.state)),
        );
        self
    }

    fn store(&self) -> &RuntimeStateStore {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the node was opened with a store")
    }

    /// Publishes that the branch holds `rows` rows.
    fn hold(&self, rows: u64) -> ReordererGeneration {
        self.hold_with_notes(rows, 10)
    }

    /// Publishes that the branch holds `rows` rows, each with a note of `note_bytes`.
    fn hold_with_notes(&self, rows: u64, note_bytes: usize) -> ReordererGeneration {
        let mut batches = Vec::new();
        for arrival in 0..rows {
            batches.push(HeldBatch {
                received_at: Timestamp::from_unix_nanos(5),
                rows: vec![HeldRowsFixture::numbered_row(rows, arrival, note_bytes)],
            });
        }
        let route = HeldRoute {
            relay: named("ordered"),
            batches: batches.len(),
            rows,
            flush_at: None,
        };
        let held = self.fixture.generation(41, rows, batches, vec![route]);
        self.state.publish(Some(held.clone()));
        held
    }

    async fn save(&self) -> CheckpointRevision {
        self.state
            .store_newest(
                self.store(),
                self.runtime.executor(),
                &self.runtime.inner.snapshot_staging,
            )
            .await
            .assured("the newest publication saves")
    }

    fn stored(&self) -> Option<PersistedRuntimeStateEntry> {
        self.store()
            .latest_snapshot(&self.placement)
            .assured("the store reads")
    }

    /// What the handoff of the branch's unit carries for it.
    async fn handed_over(&self) -> PersistedRuntimeStateEntry {
        self.runtime
            .uncaptured_handoff_checkpoint(&self.placement)
            .await
            .assured("the store reads")
            .assured("the store holds a copy of the branch")
    }

    /// The revision a replica that holds `after` is answered with.
    async fn answered(&self, after: Option<CheckpointRevision>) -> Option<u64> {
        let state = self
            .runtime
            .inner
            .state_replication_routing
            .resolve(&self.placement)
            .assured("the node runs the branch")
            .state();
        let request = StateReplicationRequest {
            placement: self.placement.clone(),
            state,
            owner: true,
        };
        let source = self
            .runtime
            .answer_state_sync_request(request, after)
            .await
            .assured("the store takes and reads the newest publication")?;
        Some(source.lsm())
    }

    /// What the next branch of the key continues with, on a node that received `copy`.
    async fn continued(&self, copy: PersistedRuntimeStateEntry) -> Option<ReordererGeneration> {
        let executor = self.runtime.executor();
        let charge = executor
            .reserve(MemoryClass::Bulk, copy.payload.len().arch_into())
            .await
            .assured("a few rows fit the bulk class");
        let next = ReplicatedReordererState::new(
            self.placement.clone(),
            Some((copy, charge)),
            &self.fixture.schemas,
            executor,
        )
        .await
        .assured("a copy this node made opens");
        next.generations.load().value.clone()
    }
}

/// A planned move carries that the branch holds nothing: its rows are refused as it stops, and
/// their sources send them again. The node saves that copy before the other node reads it, in place
/// of the rows of the last periodic snapshot.
#[nervix_primitives::test]
async fn a_planned_move_carries_no_row_of_a_branch_it_froze() {
    let node = KeepingNode::running();
    node.hold(3);
    node.save().await;
    assert!(node.state.withdraw_rows(), "the branch held rows");

    let carried = node.handed_over().await;
    assert_eq!(carried.lsm, 2);
    assert_eq!(node.stored().as_ref(), Some(&carried));
    assert!(node.continued(carried).await.is_none());
}

/// A copy of a branch this node never built, as after an enforced stop of its domain, travels as it
/// was saved. Nobody was told anything about its rows, so the next owner continues with them.
#[nervix_primitives::test]
async fn a_planned_move_carries_the_saved_rows_of_a_branch_it_does_not_run() {
    let node = KeepingNode::new();
    let held = node.hold(3);
    node.save().await;

    let carried = node.handed_over().await;
    assert_eq!(carried.lsm, 1);
    let continued = node
        .continued(carried)
        .await
        .assured("the saved branch had not ended");
    assert_same_rows(&continued, &held);
}

/// A replica is answered with the newest publication, which the node saves first, and with nothing
/// while it already holds it.
#[nervix_primitives::test]
async fn a_replica_is_answered_with_the_newest_rows_once_they_are_saved() {
    let node = KeepingNode::running();
    let first = node.hold(1);
    assert!(node.stored().is_none(), "a publication alone saves nothing");
    assert_eq!(node.answered(None).await, Some(1));
    let saved = node.stored().assured("the node saved what it offered");
    let revision = CheckpointRevision::new(saved.lineage, saved.lsm);
    assert_eq!(node.answered(Some(revision)).await, None);
    let continued = node.continued(saved).await.assured("the branch holds rows");
    assert_same_rows(&continued, &first);

    let second = node.hold(4);
    assert_eq!(node.answered(Some(revision)).await, Some(2));
    let saved = node.stored().assured("the node saved what it offered");
    let continued = node.continued(saved).await.assured("the branch holds rows");
    assert_same_rows(&continued, &second);
}

/// While the staging area is full, a replica is answered with the rows saved last instead of
/// waiting. The branch's snapshot task then saves the newest ones as soon as the area has room,
/// long before its next interval, so the replica gets them too.
#[nervix_primitives::test]
async fn a_replica_catches_up_once_a_full_staging_area_has_room() {
    let node = KeepingNode::running_within(16);
    let (stop, _) = watch::channel(false);
    let (snapshot_requests, _served) = mpsc::channel(1);
    let saves = node
        .runtime
        .spawn_published_branch_state_snapshot_task(
            &stop,
            PublishedBranchState::Reorderer(Arc::clone(&node.state)),
            snapshot_requests,
            (),
        )
        .assured("a node with a store saves its branches");
    node.hold(1);
    let saved = node.save().await;
    let other = node
        .runtime
        .snapshot_staging()
        .reserve(8 * 1024 * 1024)
        .await
        .assured("an empty area has room for one file");

    // More than one snapshot section of rows is saved through a file.
    let newest = node.hold_with_notes(12, 1024 * 1024);
    assert_eq!(node.answered(None).await, Some(saved.lsm));
    assert_eq!(
        node.answered(Some(saved)).await,
        None,
        "the replica holds the newest saved copy"
    );
    assert_eq!(
        node.stored().assured("the first copy was saved").lsm,
        saved.lsm
    );

    drop(other);
    let caught_up = nervix_primitives::time::timeout(PROGRESS, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let stored = node.stored().assured("the first copy was saved");
            if stored.lsm > saved.lsm {
                return stored;
            }
            nervix_primitives::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the branch's rows are saved once the staging area has room");
    assert_eq!(caught_up.lsm, 2);
    assert_eq!(node.answered(Some(saved)).await, Some(2));
    let continued = node
        .continued(caught_up)
        .await
        .assured("the branch holds rows");
    assert_same_rows(&continued, &newest);
    stop.send_replace(true);
    saves
        .await
        .assured("the snapshot task ends with its branch");
}

/// A forced recovery that finds no copy of a branch reports the reset, and stages a copy that holds
/// nothing for the owner that takes over.
#[nervix_primitives::test]
async fn a_forced_recovery_without_a_surviving_copy_starts_the_branch_empty() {
    let node = KeepingNode::new();
    let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(5);
    let recovered = node
        .runtime
        .forced_recovery_checkpoint(&node.placement, &[], deadline)
        .await
        .assured("a recovery without live sources prepares within its budget");
    assert!(recovered.copy.is_none());
    assert_eq!(
        recovered.reset_cause,
        OwnershipStateResetCause::MissingCheckpoint
    );

    let staged = node
        .runtime
        .empty_forced_branch_state_snapshot(&node.placement)
        .await
        .assured("an empty copy encodes");
    assert_eq!(staged.lsm, 0);
    assert!(node.continued(staged).await.is_none());
}
