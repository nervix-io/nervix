//! What ends the wait of an installed claim, and what the save beside a unit's loop stores for it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of which stored revision ends a claim's wait, of when a failed save is
//!   tried again, and of what one save stores, waits for and leaves behind as its unit ends, or as
//!   the unit's owner history goes on.
//! - **Depends on.** The production accounting and save, the runtime's executor and state store in
//!   a temporary directory.
//! - **Must not know.** How a key's state moves between units, or when a unit's own lifecycle
//!   snapshots and offers fall due.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_models::{CheckpointLineage, CheckpointRevision, ModelKind, ModelName, Timestamp, Unit};
use nervix_primitives::time::{sleep, timeout};

use super::*;
use crate::runtime::{
    RuntimeEnvironment, RuntimeSettings, RuntimeStateKind,
    branch_lru_state::{decode_branch_lru_snapshot, encode_branch_lru_snapshot},
    test_fixtures::{
        domain, install_unpaced_test_domain, named, publish_state_identity, small_bulk_executor,
        string_branch_key,
    },
};

/// How long a test waits for something that happens at once, so a regression that leaves it waiting
/// fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(30);

/// The owner history a unit of these tests starts in.
const FIRST_HISTORY: CheckpointLineage = CheckpointLineage::new(0);

/// An owner history that began after [`FIRST_HISTORY`].
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(9);

/// A claimant unit on a node of its own, whose lifecycle a save stores.
struct SavingUnit {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
}

impl SavingUnit {
    /// A unit whose node runs its admitted work on `executor` and keeps its state in `directory`,
    /// or keeps none.
    fn new(executor: Executor, directory: Option<&tempfile::TempDir>) -> Self {
        let db = directory.map(|directory| {
            fjall::Database::builder(directory.path())
                .open()
                .expect("the state database opens")
        });
        let environment = RuntimeEnvironment {
            db,
            ..RuntimeEnvironment::transient(executor)
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(60)), None)
            .expect("the runtime settings declare no validation");
        let runtime =
            Runtime::with_environment(environment, settings).expect("the runtime opens its state");
        let domain = domain("saved");
        install_unpaced_test_domain(&runtime, &domain);
        let processor = named::<ModelName>("seen_orders");
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Deduplicator,
            processor.clone(),
        );
        let placement = runtime
            .state_placement_for_unit(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Deduplicator,
                processor,
                Unit::SINGLE,
                None,
            )
            .expect("the unit's lifecycle is placed");
        Self { runtime, placement }
    }

    /// The lifecycle the unit's store holds.
    fn stored(&self) -> Option<SavedLifecycle> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.placement)
            .expect("the state store reads the lifecycle")?;
        Some(SavedLifecycle::of(&stored))
    }

    /// The lifecycle the unit's node holds in memory, which the unit's next start in the same
    /// process goes on from.
    fn held(&self) -> Option<SavedLifecycle> {
        let held = self.runtime.branch_lifecycle(&self.placement)?.latest()?;
        Some(SavedLifecycle::of(held.snapshot()))
    }
}

/// Takes the free room of `executor`'s bulk class until the save started afterwards waits for its
/// own.
struct FullBulkClass {
    executor: Executor,
    /// The room the class had free before.
    free: u64,
    held: Reservation,
}

impl FullBulkClass {
    /// Leaves the class one byte, which the next charge takes as it begins to wait.
    fn of(executor: &Executor) -> Self {
        let free = executor.memory(MemoryClass::Bulk).available_bytes();
        let held = executor
            .try_reserve(
                MemoryClass::Bulk,
                free.checked_sub(1)
                    .expect("an idle bulk class has more than one byte free"),
            )
            .expect("the idle bulk class admits all but one byte of its free room");
        Self {
            executor: executor.clone(),
            free,
            held,
        }
    }

    fn free_bytes(&self) -> u64 {
        self.executor.memory(MemoryClass::Bulk).available_bytes()
    }

    async fn until_a_save_waits(&self) {
        timeout(WAIT, async {
            while self.free_bytes() != 0 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the save waits for room in the full bulk class");
    }

    /// Frees the room again, and returns the class to what it was.
    fn release(self) -> (Executor, u64) {
        drop(self.held);
        (self.executor, self.free)
    }
}

/// One saved lifecycle: its owner history and revision, and each branch's key and incarnation.
#[derive(Debug, PartialEq, Eq)]
struct SavedLifecycle {
    revision: CheckpointRevision,
    branches: Vec<(Option<BranchKey>, u64)>,
}

impl SavedLifecycle {
    fn of(snapshot: &PersistedRuntimeStateEntry) -> Self {
        let mut branches = Vec::new();
        for branch in
            decode_branch_lru_snapshot(&snapshot.payload).expect("the saved lifecycle decodes")
        {
            branches.push((branch.key, branch.incarnation));
        }
        Self {
            revision: snapshot.revision(),
            branches,
        }
    }

    /// What a save of `lifecycle_of(count)` at `revision` leaves behind.
    fn expected(revision: u64, count: u64) -> Option<Self> {
        Self::expected_in(FIRST_HISTORY, revision, count)
    }

    /// What a save of `lifecycle_of(count)` at `revision` leaves behind in the owner history
    /// `history`.
    fn expected_in(history: CheckpointLineage, revision: u64, count: u64) -> Option<Self> {
        let mut branches = Vec::new();
        for branch in lifecycle_of(count) {
            branches.push((branch.key, branch.incarnation));
        }
        Some(Self {
            revision: CheckpointRevision::new(history, revision),
            branches,
        })
    }
}

/// The lifecycle of `lifecycle_of(count)` as an owner stores it at `revision` in `history`.
fn stored_lifecycle(
    history: CheckpointLineage,
    revision: u64,
    count: u64,
) -> PersistedRuntimeStateEntry {
    PersistedRuntimeStateEntry {
        lineage: history,
        lsm: revision,
        payload: encode_branch_lru_snapshot(&lifecycle_of(count))
            .expect("the owner's lifecycle encodes"),
    }
}

/// The lifecycle of `count` branches, whose incarnations count from 1.
fn lifecycle_of(count: u64) -> Vec<BranchSnapshotEntry<Option<BranchKey>>> {
    let mut branches = Vec::new();
    for incarnation in 1..=count {
        branches.push(BranchSnapshotEntry {
            key: string_branch_key("tenant", &format!("tenant-{incarnation}")),
            last_ingestion: Timestamp::from_unix_nanos(1_000),
            incarnation,
        });
    }
    branches
}

/// An installed claim waits until a stored lifecycle names its key. One of an earlier revision,
/// such as the save that was already running as the claim installed, does not end its wait.
#[test]
fn a_claim_waits_for_a_stored_lifecycle_of_its_revision_or_a_newer_one() {
    let mut lifecycle = ClaimedLifecycle::new(RuntimeReconnectBackoff::default());
    assert!(
        !lifecycle.owes_save(),
        "a unit no claim waits in stores nothing for one"
    );
    let first = lifecycle.await_stored(3);
    let mut second = std::pin::pin!(lifecycle.await_stored(5).reached());
    assert!(lifecycle.owes_save());

    lifecycle.observe_stored(4);
    assert_eq!(first.reached().now_or_never(), Some(true));
    assert_eq!(second.as_mut().now_or_never(), None);
    assert!(
        lifecycle.owes_save(),
        "the stored lifecycle does not name the second claim's key"
    );

    lifecycle.observe_stored(5);
    assert_eq!(second.now_or_never(), Some(true));
    assert!(
        !lifecycle.owes_save(),
        "one save covers every claim it names"
    );
}

/// A failed save is tried again at its backoff's pace, and only while a claim waits for it: any
/// other save of the lifecycle that covers the claim ends the retry with the wait.
#[test]
fn a_failed_save_is_tried_again_after_its_backoff_only_while_a_claim_waits() {
    let mut lifecycle = ClaimedLifecycle::new(RuntimeReconnectBackoff::default());
    lifecycle.save_failed();
    assert_eq!(
        lifecycle.next_retry(),
        None,
        "no claim waits for the save that failed"
    );

    let claim = lifecycle.await_stored(3);
    let failed_at = Instant::now();
    lifecycle.save_failed();
    let retry_at = lifecycle
        .next_retry()
        .expect("a failed save that a claim waits for is tried again");
    assert!(retry_at > failed_at);
    lifecycle.retry_due(failed_at);
    assert!(
        !lifecycle.owes_save(),
        "the failed save waits for its next attempt"
    );
    lifecycle.retry_due(retry_at);
    assert!(lifecycle.owes_save(), "the next attempt is due");
    assert_eq!(lifecycle.next_retry(), None);

    lifecycle.save_failed();
    lifecycle.observe_stored(3);
    assert_eq!(
        lifecycle.next_retry(),
        None,
        "another save stored what the claim waited for"
    );
    assert!(!lifecycle.owes_save());
    assert_eq!(claim.reached().now_or_never(), Some(true));
}

/// The claims of a unit end with its moves, so a claim still waiting then learns that no stored
/// lifecycle names its key.
#[test]
fn a_claim_whose_unit_ended_its_moves_learns_that_no_lifecycle_names_its_key() {
    let mut lifecycle = ClaimedLifecycle::new(RuntimeReconnectBackoff::default());
    let claim = lifecycle.await_stored(3);
    drop(lifecycle);
    assert_eq!(claim.reached().now_or_never(), Some(false));
}

/// A save stores the lifecycle it was given, whole and under its revision, and leaves the same one
/// in the node's memory. A unit that is started again in the same process goes on from that one, so
/// it never falls behind what the store holds.
#[nervix_primitives::test]
async fn a_save_leaves_the_same_lifecycle_in_the_store_and_in_the_nodes_memory() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    let mut save = ClaimedLifecycleSave::default();
    assert!(!save.runs());
    assert!(
        save.finish().await.is_none(),
        "a unit that never started a save ends without one"
    );

    save.start(&unit.runtime, unit.placement.clone(), 7, lifecycle_of(2));
    assert!(save.runs());
    let end = timeout(WAIT, save.until_ended())
        .await
        .expect("the save ends");
    assert!(
        matches!(end, Some(LifecycleSaveEnd::Stored { revision: 7 })),
        "the save stored its lifecycle, found {end:?}"
    );
    assert!(!save.runs(), "the next save may start");
    assert_eq!(unit.stored(), SavedLifecycle::expected(7, 2));
    assert_eq!(unit.held(), SavedLifecycle::expected(7, 2));
}

/// A lifecycle the unit stored itself while the save waited stays: the save keeps the newer one,
/// and its claims are settled all the same, because the newer one names their keys too.
#[nervix_primitives::test]
async fn a_save_never_replaces_a_newer_lifecycle_and_settles_its_claims_all_the_same() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    let mut save = ClaimedLifecycleSave::default();
    for (revision, branches) in [(9, 3), (7, 2)] {
        save.start(
            &unit.runtime,
            unit.placement.clone(),
            revision,
            lifecycle_of(branches),
        );
        let end = timeout(WAIT, save.until_ended())
            .await
            .expect("the save ends");
        assert!(
            matches!(end, Some(LifecycleSaveEnd::Stored { revision: stored }) if stored == revision),
            "the store holds the lifecycle or a newer one, found {end:?}"
        );
    }
    assert_eq!(unit.stored(), SavedLifecycle::expected(9, 3));
    assert_eq!(unit.held(), SavedLifecycle::expected(9, 3));
}

/// A save waits for its memory without holding back its unit, and gives its place up as the unit
/// ends: nothing is stored, and the memory it had taken is free again.
#[nervix_primitives::test]
async fn a_save_that_still_waits_for_memory_is_withdrawn_as_its_unit_ends() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = Executor::default();
    let unit = SavingUnit::new(executor.clone(), Some(&directory));
    let full = FullBulkClass::of(&executor);
    let mut save = ClaimedLifecycleSave::default();
    save.start(&unit.runtime, unit.placement.clone(), 7, lifecycle_of(2));
    full.until_a_save_waits().await;
    let end = timeout(WAIT, save.finish())
        .await
        .expect("a save that waits for memory ends with its unit");
    assert!(
        matches!(end, Some(LifecycleSaveEnd::Withdrawn)),
        "the save gave its place up, found {end:?}"
    );
    assert!(!save.runs());
    assert_eq!(unit.stored(), None, "a withdrawn save stores nothing");
    assert_eq!(unit.held(), None, "a withdrawn save leaves nothing behind");
    let (executor, free) = full.release();
    assert_eq!(executor.memory(MemoryClass::Bulk).available_bytes(), free);
}

/// A save can wait for its memory while its node learns that a later history of the same owner
/// began. The lifecycle the node held went on into that history, and the one the save brings
/// follows it there: held in the history the save began in, it would lose to its own predecessor,
/// and a unit started again in the same process would go on without the claimed key.
#[nervix_primitives::test]
async fn a_save_that_waits_while_a_later_owner_history_begins_ends_up_in_it() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = Executor::default();
    let unit = SavingUnit::new(executor.clone(), Some(&directory));
    let lifecycle = unit.runtime.replicated_branch_lifecycle(&unit.placement);
    lifecycle.publish(stored_lifecycle(FIRST_HISTORY, 6, 1));

    let full = FullBulkClass::of(&executor);
    let mut save = ClaimedLifecycleSave::default();
    save.start(&unit.runtime, unit.placement.clone(), 7, lifecycle_of(2));
    full.until_a_save_waits().await;
    unit.placement.checkpoint_lineage.store(LATER_HISTORY);
    lifecycle.advance_lineage(LATER_HISTORY);
    assert_eq!(
        unit.held(),
        SavedLifecycle::expected_in(LATER_HISTORY, 6, 1)
    );
    full.release();

    let end = timeout(WAIT, save.until_ended())
        .await
        .expect("the save ends");
    assert!(
        matches!(end, Some(LifecycleSaveEnd::Stored { revision: 7 })),
        "the save stored its lifecycle, found {end:?}"
    );
    let expected = SavedLifecycle::expected_in(LATER_HISTORY, 7, 2);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
}

/// The store keeps the lifecycle of the unit's later owner instead of one the earlier owner still
/// saves. That later owner never learned of the claims that wait for the save, so they are not
/// settled, and their holders keep the keys.
#[nervix_primitives::test]
async fn a_save_settles_nothing_when_the_store_keeps_another_owners_lifecycle() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    unit.runtime
        .inner
        .state_store
        .as_ref()
        .expect("the node keeps its state")
        .persist_captured_snapshot(&unit.placement, &stored_lifecycle(LATER_HISTORY, 12, 1))
        .expect("the later owner's lifecycle is stored");

    let mut save = ClaimedLifecycleSave::default();
    save.start(&unit.runtime, unit.placement.clone(), 7, lifecycle_of(2));
    let end = timeout(WAIT, save.until_ended())
        .await
        .expect("the save ends");
    let Some(LifecycleSaveEnd::Failed(error)) = end else {
        panic!("no lifecycle that names the claimed keys is stored, found {end:?}");
    };
    assert!(
        matches!(
            error.current_context(),
            BranchLruSnapshotError::Superseded { lsm: 7 }
        ),
        "the save names what the store did not take, found {error:?}"
    );
    assert_eq!(
        unit.stored(),
        SavedLifecycle::expected_in(LATER_HISTORY, 12, 1)
    );
}

/// The bulk class can never admit a lifecycle whose save needs more than the whole class has. Such
/// a save ends at once and says so, instead of a failure that a later attempt could repair, and it
/// stores nothing.
#[nervix_primitives::test]
async fn a_save_that_exceeds_the_whole_bulk_class_says_that_its_lifecycle_is_too_large() {
    const BRANCHES: u64 = 8_000;

    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(small_bulk_executor(), Some(&directory));
    let mut save = ClaimedLifecycleSave::default();
    save.start(
        &unit.runtime,
        unit.placement.clone(),
        BRANCHES,
        lifecycle_of(BRANCHES),
    );
    let end = timeout(WAIT, save.until_ended())
        .await
        .expect("the save ends");
    let Some(LifecycleSaveEnd::Oversized(error)) = end else {
        panic!("a save beyond the whole bulk class names its size, found {end:?}");
    };
    assert!(
        matches!(
            error.current_context(),
            BranchLruSnapshotError::Admission { entries: 8_000 }
        ),
        "the save names what was not admitted, found {error:?}"
    );
    assert_eq!(unit.stored(), None);
    assert_eq!(unit.held(), None);
}

/// A node without a state store keeps no branch past its process, so its claims have no stored
/// lifecycle to wait for.
#[nervix_primitives::test]
async fn a_node_without_a_state_store_settles_its_claims_at_once() {
    let unit = SavingUnit::new(Executor::default(), None);
    let mut save = ClaimedLifecycleSave::default();
    save.start(&unit.runtime, unit.placement.clone(), 7, lifecycle_of(2));
    let end = timeout(WAIT, save.until_ended())
        .await
        .expect("the save ends");
    assert!(
        matches!(end, Some(LifecycleSaveEnd::Stored { revision: 7 })),
        "nothing is missing on such a node, found {end:?}"
    );
}
