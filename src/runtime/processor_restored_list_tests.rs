//! A processor unit that brought its branches back shares the list that names them.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a unit which restored its list of branches holds it for its replicas and
//!   hands it to one that lacks it before any of its branches changes, that it does so with its next
//!   snapshot when it could not store the list, that a unit which takes over on its node does not
//!   save a list again that its predecessor published, and that it stores the one its predecessor
//!   published and left unstored.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop, the owner's answer to a replica and a state store whose writes a test can fail.
//! - **Must not know.** How a replica stores a copy, or why a unit was given one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    LocalDatabase, LocalDatabaseOperation, LocalDatabaseStore, StateInspectionBranchSelection,
};

use super::{lifecycle_offers::offered_branches, *};
use crate::local_database::testing::RecordedFailures;

/// The number of the list the unit left in the store.
const LIST: u64 = 5;

/// The unit's two branches.
struct TwoBranches {
    alpha: Option<BranchKey>,
    beta: Option<BranchKey>,
}

impl TwoBranches {
    fn new() -> Self {
        Self {
            alpha: string_branch_key("tenant", "alpha"),
            beta: string_branch_key("tenant", "beta"),
        }
    }

    /// Leaves what a stopped node leaves in its store: the unit's list, numbered [`LIST`], and the
    /// window each branch has open.
    async fn store(&self, fixture: &OpenWindowFixture, runtime: &Runtime, domain: &DomainName) {
        let branches = [
            OpenBranch {
                key: self.alpha.clone(),
                incarnation: 3,
                latency: 10,
            },
            OpenBranch {
                key: self.beta.clone(),
                incarnation: 4,
                latency: 100,
            },
        ];
        fixture
            .store_checkpoints(runtime, domain, LIST, &branches)
            .await;
    }

    /// How a list that names both of them reads.
    fn named(&self) -> BTreeSet<String> {
        let mut named = BTreeSet::new();
        for branch in [&self.alpha, &self.beta] {
            let key = branch.as_ref().expect("the fixture's branches have keys");
            named.insert(key.as_str().to_string());
        }
        named
    }
}

/// Waits until `processor` has brought its branches back. It refuses to name them until then.
async fn until_restored(processor: &RunningProcessor) {
    timeout(WAIT, async {
        while processor
            .inspected_branches(StateInspectionBranchSelection::All)
            .await
            .is_err()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unit brings its branches back");
}

/// A replica copies the state of a branch only once it holds a list that names the branch. A unit
/// that starts over reads its list from the store. With the same two branches going on, the list
/// does not change, so a replica assigned from now on can learn it only if the unit hands out the
/// one it restored.
#[nervix_primitives::test]
async fn a_unit_hands_the_list_it_restored_to_a_replica_that_lacks_it() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let branches = TwoBranches::new();
    branches.store(&fixture, &runtime, &domain).await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    until_restored(&processor).await;

    let list = branch_lru_placement(&runtime, &domain, &fixture.template)
        .expect("the unit's list is placed");
    let answered = runtime
        .capture_state_checkpoint(&list, None)
        .await
        .expect("the unit's node answers the replica");
    let answered = match answered {
        Some(list) => Some(list.describe().await.lsm),
        None => None,
    };
    let offered = offered_branches(&fixture, &runtime, &domain);
    processor.stop().await;

    assert_eq!(answered, Some(LIST), "the replica gets the restored list");
    assert_eq!(
        offered,
        Some(branches.named()),
        "an offer to the replicas names the restored list"
    );
}

/// A unit runs its branches also when it could not store the list it restored, and hands out
/// nothing it did not store. Its next snapshot then stores and hands out the list, although no
/// branch changed.
#[nervix_primitives::test]
async fn a_unit_that_could_not_store_the_list_it_restored_hands_it_out_with_its_next_snapshot() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let failures = RecordedFailures::new();
    let database = fjall::Database::builder(directory.path())
        .open()
        .expect("the state database opens");
    let environment = RuntimeEnvironment {
        db: Some(database),
        database_failures: failures.handle(LocalDatabase::Node),
        ..RuntimeEnvironment::transient(Executor::default())
    };
    let runtime = Runtime::with_environment(environment, RuntimeSettings::default())
        .expect("the runtime opens its state store");
    let domain = domain("restarted");
    install_unpaced_test_domain(&runtime, &domain);
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::WindowProcessor,
        fixture.processor.clone(),
    );
    let branches = TwoBranches::new();
    branches.store(&fixture, &runtime, &domain).await;
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let mut instances = ProcessorBranches::new();
    let mut last_persisted_lru_lsm = 0;
    let mut restore = PendingProcessorBranchRestore::new(Vec::new());

    failures.fail_next(
        LocalDatabase::Node,
        LocalDatabaseStore::RuntimeState,
        LocalDatabaseOperation::Write,
    );
    attempt_once(
        &mut restore,
        &context,
        &fixture.template,
        &mut instances,
        &mut last_persisted_lru_lsm,
    )
    .await
    .expect("the unit runs its branches although their list was not stored");
    assert_eq!(failures.failures().len(), 1, "storing the list failed");
    assert_eq!(instances.states().len(), 2, "both branches are back");
    assert_eq!(
        offered_branches(&fixture, &runtime, &domain),
        None,
        "a list that was not stored is not handed out"
    );

    // What the unit's loop does at every snapshot.
    persist_branch_lru_snapshot(
        &runtime,
        &domain,
        &fixture.template,
        &instances,
        &mut last_persisted_lru_lsm,
    )
    .expect("the next snapshot stores the list");
    assert_eq!(last_persisted_lru_lsm, LIST);
    assert_eq!(
        offered_branches(&fixture, &runtime, &domain),
        Some(branches.named()),
        "the next snapshot hands the list out"
    );
}

/// A unit that takes over from its predecessor on the same node, as an alteration replaces it,
/// brings back branches whose list the predecessor published. Nothing changed, so it neither
/// stores the list nor offers it to the replicas once more.
#[nervix_primitives::test]
async fn a_unit_that_takes_over_on_its_node_does_not_publish_its_list_again() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let branches = TwoBranches::new();
    branches.store(&fixture, &runtime, &domain).await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let placement = branch_lru_placement(&runtime, &domain, &fixture.template)
        .expect("the unit's list is placed");
    let published = || {
        runtime
            .branch_lifecycle(&placement)
            .expect("the unit's node holds its list")
            .latest()
            .expect("the unit published its list")
    };

    let predecessor = fixture.start(&runtime, &domain, &input, Vec::new());
    until_restored(&predecessor).await;
    let before = published();
    let handoffs = predecessor.handoff().await;
    assert_eq!(
        handoffs.len(),
        2,
        "the predecessor hands both branches over"
    );
    let successor = fixture.start(&runtime, &domain, &input, handoffs);
    until_restored(&successor).await;
    let after = published();
    successor.stop().await;

    assert!(
        StdArc::ptr_eq(&before, &after),
        "the list the predecessor published stands"
    );
}

/// The replicas can have been told of a list that only the memory of the unit's node holds: a
/// processor without a parametrizer tells them of its one branch before it stores the list, and an
/// enforced stop can cut it off in between. The next start goes on from that list, and no branch
/// changes it any more, so the start stores it. Otherwise a crash would bring the older one back.
#[nervix_primitives::test]
async fn a_unit_stores_the_list_it_restored_when_only_its_nodes_memory_held_it() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let branches = TwoBranches::new();
    branches.store(&fixture, &runtime, &domain).await;
    let placement = branch_lru_placement(&runtime, &domain, &fixture.template)
        .expect("the unit's list is placed");
    let stored = || {
        runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the state store reads the list")
            .expect("the store keeps a list of the unit")
    };
    let mut told = stored();
    told.lsm = LIST + 1;
    runtime
        .replicated_branch_lifecycle(&placement)
        .publish(told);
    assert_eq!(stored().lsm, LIST, "only the memory has the later list");

    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    until_restored(&processor).await;
    let left_to_a_crash = stored().lsm;
    processor.stop().await;

    assert_eq!(left_to_a_crash, LIST + 1);
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_asked_saves_tests.rs"]
mod asked_saves;
