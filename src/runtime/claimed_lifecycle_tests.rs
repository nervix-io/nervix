//! What ends the wait of an installed claim, and what the save beside a unit's loop stores for it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of which stored revision ends a claim's wait, of when a failed save is
//!   tried again, and of what one save stores, waits for and leaves behind as its unit ends.
//! - **Depends on.** The production accounting and save, the runtime's executor and state store in a
//!   temporary directory.
//! - **Must not know.** How a key's state moves between units, or when a unit's own lifecycle
//!   snapshots and offers fall due.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_execution::{ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_models::{ModelKind, ModelName, Timestamp, Unit};
use nervix_primitives::time::{sleep, timeout};
use ubyte::ByteUnit;

use super::*;
use crate::runtime::{
    RuntimeEnvironment, RuntimeSettings, RuntimeStateKind,
    branch_lru_state::decode_branch_lru_snapshot,
    test_fixtures::{
        domain, install_unpaced_test_domain, named, publish_state_identity, string_branch_key,
    },
};

/// How long a test waits for something that happens at once, so a regression that leaves it waiting
/// fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(30);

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

    /// The lifecycle the unit's store holds, as its revision and each branch's key and incarnation.
    fn stored(&self) -> Option<(u64, Vec<(Option<BranchKey>, u64)>)> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.placement)
            .expect("the state store reads the lifecycle")?;
        let mut branches = Vec::new();
        for branch in
            decode_branch_lru_snapshot(&stored.payload).expect("the stored lifecycle decodes")
        {
            branches.push((branch.key, branch.incarnation));
        }
        Some((stored.lsm, branches))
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

/// A save stores the lifecycle it was given, whole and under its revision. It neither publishes nor
/// offers it, which the unit's own snapshots and paced offers do.
#[nervix_primitives::test]
async fn a_save_stores_the_lifecycle_and_leaves_its_publication_to_the_unit() {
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
    assert_eq!(
        unit.stored(),
        Some((
            7,
            vec![
                (string_branch_key("tenant", "tenant-1"), 1),
                (string_branch_key("tenant", "tenant-2"), 2),
            ]
        ))
    );
    let published = unit
        .runtime
        .branch_lifecycle(&unit.placement)
        .and_then(|lifecycle| lifecycle.latest());
    assert!(
        published.is_none(),
        "the unit publishes its lifecycle at its own cadence"
    );
}

/// A lifecycle the unit stored itself while the save waited stays: the save keeps the newer one, and
/// its claims are settled all the same, because the newer one names their keys too.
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
    let (revision, branches) = unit.stored().expect("the store holds a lifecycle");
    assert_eq!((revision, branches.len()), (9, 3));
}

/// A save waits for its memory without holding back its unit, and gives its place up as the unit
/// ends: nothing is stored, and the memory it had taken is free again.
#[nervix_primitives::test]
async fn a_save_that_still_waits_for_memory_is_withdrawn_as_its_unit_ends() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = Executor::default();
    let unit = SavingUnit::new(executor.clone(), Some(&directory));
    let free = executor.memory(MemoryClass::Bulk).available_bytes();
    let held = executor
        .try_reserve(
            MemoryClass::Bulk,
            free.checked_sub(1)
                .expect("an idle bulk class has more than one byte free"),
        )
        .expect("the idle bulk class admits all but one byte of its free room");

    let mut save = ClaimedLifecycleSave::default();
    save.start(&unit.runtime, unit.placement.clone(), 7, lifecycle_of(2));
    // A waiting charge takes the byte left, so the class is empty once the save waits.
    timeout(WAIT, async {
        while executor.memory(MemoryClass::Bulk).available_bytes() != 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the save waits for room in the full bulk class");
    let end = timeout(WAIT, save.finish())
        .await
        .expect("a save that waits for memory ends with its unit");
    assert!(
        matches!(end, Some(LifecycleSaveEnd::Withdrawn)),
        "the save gave its place up, found {end:?}"
    );
    assert!(!save.runs());
    assert_eq!(unit.stored(), None, "a withdrawn save stores nothing");
    drop(held);
    assert_eq!(executor.memory(MemoryClass::Bulk).available_bytes(), free);
}

/// A lifecycle whose save needs more than the whole bulk class can never be admitted, so the save
/// fails at once and stores nothing. The unit's own snapshot, which takes no charge, stores it.
#[nervix_primitives::test]
async fn a_save_that_exceeds_the_whole_bulk_class_fails_at_once() {
    const BRANCHES: u64 = 8_000;

    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            bulk: ByteUnit::Kibibyte(512),
            ..MemoryBudgets::default()
        },
        limits: OperationLimits {
            snapshot_section_bytes: ByteUnit::Kibibyte(64),
            snapshot_record_bytes: ByteUnit::Kibibyte(16),
            snapshot_header_bytes: ByteUnit::Kibibyte(16),
            bulk_chunk_bytes: ByteUnit::Kibibyte(16),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect("a small bulk budget above two sections is valid");
    let unit = SavingUnit::new(executor, Some(&directory));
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
    let Some(LifecycleSaveEnd::Failed(error)) = end else {
        panic!("a save beyond the whole bulk class fails, found {end:?}");
    };
    assert!(
        matches!(
            error.current_context(),
            BranchLruSnapshotError::Admission { entries: 8_000 }
        ),
        "the save names what was not admitted, found {error:?}"
    );
    assert_eq!(unit.stored(), None);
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
