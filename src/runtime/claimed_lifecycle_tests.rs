//! What ends the wait of an installed claim, and what the save beside a unit's loop stores for it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of which stored revision ends a claim's wait, of which claims and
//!   forgets the unit owes a save and whom that save reaches, and of what one save stores, waits
//!   for, has the unit's replicas offered and leaves behind as its unit ends, or as the unit's owner
//!   history goes on.
//! - **Depends on.** The production accounting and save, the runtime's executor and state store in
//!   a temporary directory, and the interconnect's receiving end, which stands for a replica's
//!   node.
//! - **Must not know.** How a key's state moves between units, when a unit's own lifecycle
//!   snapshots and offers fall due, or what a replica does with an offer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use futures_util::FutureExt as _;
use nervix_interconnect::{ControlEnvelope, Envelope};
use nervix_models::{
    BranchWasmStates, CheckpointLineage, CheckpointRevision, ClusterNodeName, ModelKind, ModelName,
    SchemaFingerprint, Timestamp, Unit,
};
use nervix_primitives::{
    sync::Arc,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        CheckpointOwners, RuntimeEnvironment, RuntimeSettings, RuntimeStateKind,
        ScheduledStateAssignment, ScheduledStateIdentity,
        branch_lifecycle_state::ReplicatedBranchLifecycle,
        branch_lru_state::{decode_branch_lru_snapshot, encode_branch_lru_snapshot},
        test_fixtures::{
            attach_loopback_cluster_over, connect_transports, domain, install_unpaced_test_domain,
            named, publish_state_identity, small_quiesce_executor, string_branch_key,
        },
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
            .owner_state_placement_for_unit(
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

    /// What the unit's node answers a replica that holds the lifecycle of revision `after`, or none
    /// yet.
    async fn answer_after(&self, after: Option<u64>) -> Option<SavedLifecycle> {
        let source = self
            .runtime
            .capture_state_checkpoint(&self.placement, after)
            .await
            .expect("the node answers the replica")?;
        let (answered, _charge) = self
            .runtime
            .read_in_process(source)
            .await
            .expect("the replica reads the lifecycle it is sent");
        Some(SavedLifecycle::of(&answered))
    }

    /// The lifecycle of the unit, whose changes the test offers instead of a task of the node. So
    /// what asks that task for an offer stays there for [`asks_for_an_offer`] to find.
    fn offered_by_the_test(&self) -> Arc<ReplicatedBranchLifecycle> {
        let lifecycle = self.runtime.replicated_branch_lifecycle(&self.placement);
        assert!(
            lifecycle.claim_changed_branch_offers(),
            "neither a branch of the unit nor a save started that task before"
        );
        lifecycle
    }

    /// Runs one save of `lifecycle_of(count)` at `revision`, which the unit owes as `due` says.
    async fn save(&self, revision: u64, count: u64, due: DueSave) {
        let mut save = ClaimedLifecycleSave::default();
        save.start(
            &self.runtime,
            self.placement.clone(),
            revision,
            lifecycle_of(count),
            None,
            due,
        );
        let end = timeout(WAIT, save.until_ended())
            .await
            .expect("the save ends");
        let Some(LifecycleSaveEnd::Stored {
            revision: stored,
            offered,
        }) = end
        else {
            panic!("the save stores its lifecycle, found {end:?}");
        };
        assert_eq!(stored, revision);
        assert_eq!(offered, due == DueSave::Offered);
    }
}

/// Whether something asked for the next offer of the changes of the unit whose lifecycle this is,
/// since this was asked last.
fn asks_for_an_offer(lifecycle: &ReplicatedBranchLifecycle) -> bool {
    lifecycle
        .catalog()
        .changed()
        .notified()
        .now_or_never()
        .is_some()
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
        let free = executor
            .data_memory()
            .available_bytes(nervix_execution::DataKind::Quiesce);
        let held = executor
            .try_reserve(
                nervix_execution::DataKind::Quiesce,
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
        self.executor
            .data_memory()
            .available_bytes(nervix_execution::DataKind::Quiesce)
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
        payload: encode_branch_lru_snapshot(&lifecycle_of(count), None)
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
            wasm: BranchWasmStates::none(),
            claimed_in: None,
        });
    }
    branches
}

/// The save `lifecycle` owes now, in a unit whose replicas have to keep no key it gave up.
fn due_save(lifecycle: &mut ClaimedLifecycle) -> Option<DueSave> {
    lifecycle.take_due_save(|settled| settled)
}

/// An installed claim waits until a stored lifecycle names its key. One of an earlier revision,
/// such as the save that was already running as the claim installed, does not end its wait.
#[test]
fn a_claim_waits_for_a_stored_lifecycle_of_its_revision_or_a_newer_one() {
    let mut lifecycle = ClaimedLifecycle::new();
    let first = lifecycle.await_claim(3);
    let mut second = std::pin::pin!(lifecycle.await_claim(5).reached());

    lifecycle.observe_stored(4);
    assert_eq!(first.reached().now_or_never(), Some(true));
    assert_eq!(
        second.as_mut().now_or_never(),
        None,
        "the stored lifecycle does not name the second claim's key"
    );

    lifecycle.observe_stored(5);
    assert_eq!(second.now_or_never(), Some(true));
}

/// The claims that installed before a save starts share it, and each claim is given one save: when
/// it fails, its claims wait for whatever else stores the lifecycle, and only a claim that installs
/// later asks for another.
#[test]
fn a_unit_starts_one_save_for_its_claims_and_another_only_for_a_later_claim() {
    let mut lifecycle = ClaimedLifecycle::new();
    assert_eq!(
        due_save(&mut lifecycle),
        None,
        "a unit no claim waits in stores nothing for one"
    );
    let first = lifecycle.await_claim(3);
    let second = lifecycle.await_claim(5);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::ForReplicas));
    assert_eq!(
        due_save(&mut lifecycle),
        None,
        "one save is started for both claims, and none again when it fails"
    );

    let third = lifecycle.await_claim(7);
    assert_eq!(
        due_save(&mut lifecycle),
        Some(DueSave::ForReplicas),
        "a claim that installed since asks for a save of its own"
    );
    lifecycle.observe_stored(7);
    for claim in [first, second, third] {
        assert_eq!(
            claim.reached().now_or_never(),
            Some(true),
            "the later save names the keys of the earlier claims as well"
        );
    }

    let fourth = lifecycle.await_claim(9);
    lifecycle.observe_stored(9);
    assert_eq!(fourth.reached().now_or_never(), Some(true));
    assert_eq!(
        due_save(&mut lifecycle),
        None,
        "another save stored what the claim waited for"
    );
}

/// The unit's replicas go on from a save when a claim waits for one or a settled forget needs to
/// remove a stale copy, and only for the settled forget are they offered it. An older input's forget
/// only stores the lifecycle on this node.
#[test]
fn a_save_reaches_the_replicas_for_a_claim_or_a_settled_forget() {
    let mut lifecycle = ClaimedLifecycle::new();
    let first = lifecycle.await_forget(3, false);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::ForNode));

    let claim = lifecycle.await_claim(4);
    let second = lifecycle.await_forget(5, false);
    assert_eq!(
        due_save(&mut lifecycle),
        Some(DueSave::ForReplicas),
        "the claim shares its save with the forget"
    );

    // An earlier save ends, and the shared one fails. The next is asked for by a forget alone, and
    // the claim waits for it as well.
    lifecycle.observe_stored(3);
    assert!(lifecycle.awaits_claim());
    let third = lifecycle.await_forget(6, false);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::ForReplicas));
    lifecycle.observe_stored(6);
    for wait in [first, claim, second, third] {
        assert_eq!(wait.reached().now_or_never(), Some(true));
    }

    assert!(!lifecycle.awaits_claim());
    let fourth = lifecycle.await_forget(7, false);
    assert_eq!(
        due_save(&mut lifecycle),
        Some(DueSave::ForNode),
        "the claim has its stored lifecycle"
    );
    lifecycle.observe_stored(7);
    assert_eq!(fourth.reached().now_or_never(), Some(true));

    let settled = lifecycle.await_forget(8, true);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::Offered));
    lifecycle.observe_offered(8);
    lifecycle.observe_stored(8);
    assert_eq!(settled.reached().now_or_never(), Some(true));

    let shared = lifecycle.await_claim(9);
    let settled = lifecycle.await_forget(10, true);
    assert_eq!(
        due_save(&mut lifecycle),
        Some(DueSave::Offered),
        "a claim that shares the save does not keep it from the replicas"
    );
    lifecycle.observe_offered(10);
    lifecycle.observe_stored(10);
    for wait in [shared, settled] {
        assert_eq!(wait.reached().now_or_never(), Some(true));
    }
}

/// The holder's replicas have to lose a key whose claim settled, whatever becomes of the save made
/// for that. When it fails, the removal goes with the next save, although that one was asked for by
/// a forget that alone would leave the replicas as they are. Once they are offered a lifecycle
/// without the key, such a forget is this node's own matter again.
#[test]
fn a_settled_removal_goes_with_the_next_save_until_one_is_offered() {
    let mut lifecycle = ClaimedLifecycle::new();
    let settled = lifecycle.await_forget(3, true);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::Offered));
    // That save fails.
    let older = lifecycle.await_forget(4, false);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::Offered));
    lifecycle.observe_offered(4);
    lifecycle.observe_stored(4);
    for wait in [settled, older] {
        assert_eq!(wait.reached().now_or_never(), Some(true));
    }
    assert_eq!(due_save(&mut lifecycle), None);

    let older = lifecycle.await_forget(5, false);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::ForNode));
    lifecycle.observe_stored(5);
    assert_eq!(older.reached().now_or_never(), Some(true));

    // The replicas are offered a lifecycle that still names the key of the forget which came since.
    let settled = lifecycle.await_forget(7, true);
    lifecycle.observe_offered(6);
    lifecycle.observe_stored(6);
    assert_eq!(settled.reached().now_or_never(), None);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::Offered));
}

/// Every save of the unit's own loop has the replicas offered what it stored. One that comes before
/// the save for a settled forget starts leaves nothing to do, so the same lifecycle is not written
/// twice.
#[test]
fn a_settled_forget_whose_lifecycle_the_unit_saved_and_offered_itself_asks_for_no_save() {
    let mut lifecycle = ClaimedLifecycle::new();
    let settled = lifecycle.await_forget(8, true);
    lifecycle.observe_offered(8);
    lifecycle.observe_stored(8);
    assert_eq!(settled.reached().now_or_never(), Some(true));
    assert_eq!(due_save(&mut lifecycle), None);

    let older = lifecycle.await_forget(9, false);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::ForNode));
    lifecycle.observe_stored(9);
    assert_eq!(older.reached().now_or_never(), Some(true));
}

/// One lifecycle leaves out every key the unit gave up. So the unit's replicas are not offered the
/// one saved for a settled forget while it leaves out a key they have to keep as well. That is
/// asked as the save starts, whatever was given up when the forget came. The removal waits for the
/// next save that may be offered, and asks for none itself: the store keeps the same lifecycle
/// already.
#[test]
fn a_settled_removal_waits_while_the_replicas_have_to_keep_another_key() {
    let mut lifecycle = ClaimedLifecycle::new();
    let settled = lifecycle.await_forget(3, true);
    let mut asked_for_a_settled_removal = None;
    let due = lifecycle.take_due_save(|settled| {
        asked_for_a_settled_removal = Some(settled);
        false
    });
    assert_eq!(asked_for_a_settled_removal, Some(true));
    assert_eq!(due, Some(DueSave::ForNode));

    let claim = lifecycle.await_claim(4);
    assert_eq!(
        lifecycle.take_due_save(|_| false),
        Some(DueSave::ForReplicas),
        "the claim has every replica ask for a lifecycle that names its key"
    );
    lifecycle.observe_stored(4);
    for wait in [settled, claim] {
        assert_eq!(wait.reached().now_or_never(), Some(true));
    }
    assert_eq!(due_save(&mut lifecycle), None);

    let older = lifecycle.await_forget(5, false);
    assert_eq!(due_save(&mut lifecycle), Some(DueSave::Offered));
    lifecycle.observe_offered(5);
    lifecycle.observe_stored(5);
    assert_eq!(older.reached().now_or_never(), Some(true));
}

/// The claims of a unit end with its moves, so a claim still waiting then learns that no stored
/// lifecycle names its key.
#[test]
fn a_claim_whose_unit_ended_its_moves_learns_that_no_lifecycle_names_its_key() {
    let mut lifecycle = ClaimedLifecycle::new();
    let claim = lifecycle.await_claim(3);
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

    save.start(
        &unit.runtime,
        unit.placement.clone(),
        7,
        lifecycle_of(2),
        None,
        DueSave::ForReplicas,
    );
    assert!(save.runs());
    let end = timeout(WAIT, save.until_ended())
        .await
        .expect("the save ends");
    assert!(
        matches!(
            end,
            Some(LifecycleSaveEnd::Stored {
                revision: 7,
                offered: false
            })
        ),
        "the save stored its lifecycle, found {end:?}"
    );
    assert!(!save.runs(), "the next save may start");
    assert_eq!(unit.stored(), SavedLifecycle::expected(7, 2));
    assert_eq!(unit.held(), SavedLifecycle::expected(7, 2));
}

/// A replica drops its copy of every branch its lifecycle no longer names. So a save that only
/// forgets wait for leaves the replicas with the lifecycle they were told of before, and a replica
/// that asks meanwhile, whatever it holds, gets that one. The next save for them brings both
/// together again.
#[nervix_primitives::test]
async fn a_save_for_forgets_alone_leaves_the_replicas_with_the_lifecycle_before_it() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    unit.save(6, 3, DueSave::ForReplicas).await;
    unit.save(7, 2, DueSave::ForNode).await;
    assert_eq!(unit.stored(), SavedLifecycle::expected(7, 2));
    assert_eq!(unit.held(), SavedLifecycle::expected(7, 2));
    assert_eq!(
        unit.answer_after(None).await,
        SavedLifecycle::expected(6, 3),
        "a replica without a lifecycle gets the one the others were told of"
    );
    assert_eq!(
        unit.answer_after(Some(5)).await,
        SavedLifecycle::expected(6, 3)
    );
    assert_eq!(unit.answer_after(Some(6)).await, None);

    unit.save(8, 1, DueSave::ForNode).await;
    assert_eq!(
        unit.answer_after(None).await,
        SavedLifecycle::expected(6, 3)
    );
    unit.save(9, 1, DueSave::ForReplicas).await;
    assert_eq!(
        unit.answer_after(Some(6)).await,
        SavedLifecycle::expected(9, 1)
    );
}

/// A forget that settles a claim waits until the unit's replicas confirm the lifecycle saved for it,
/// so the save asks for their next offer once the store keeps that lifecycle. A save for a claim or
/// for an older record's forget asks for none. An installed claim has every replica ask for its
/// key's state by itself, and for a lifecycle that names the key with it.
#[nervix_primitives::test]
async fn a_save_asks_for_an_offer_of_its_lifecycle_for_a_settled_forget_alone() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    let lifecycle = unit.offered_by_the_test();
    let to_offer = || lifecycle.changed_branches().lifecycle;
    unit.save(6, 3, DueSave::ForReplicas).await;
    assert!(!asks_for_an_offer(&lifecycle));
    unit.save(7, 2, DueSave::ForNode).await;
    assert!(!asks_for_an_offer(&lifecycle));
    assert_eq!(to_offer(), Some(CheckpointRevision::new(FIRST_HISTORY, 6)));

    unit.save(8, 2, DueSave::Offered).await;
    assert!(asks_for_an_offer(&lifecycle));
    assert_eq!(to_offer(), Some(CheckpointRevision::new(FIRST_HISTORY, 8)));
    assert_eq!(
        unit.answer_after(Some(6)).await,
        SavedLifecycle::expected(8, 2),
        "a replica that is offered the lifecycle gets it"
    );
}

/// A unit that restarted after its last key had moved away runs no branch, so none has started the
/// task that offers its changes. A claimant whose forget got no answer asks such a unit again, and
/// the answer waits for the unit's replicas. So the first save that has to be offered starts that
/// task, and the next one goes with its next offer. The unit still counts as one of which no branch
/// published state here.
#[nervix_primitives::test]
async fn a_replica_is_offered_the_saves_of_a_unit_that_runs_no_branch() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    let [local, copying] = ["node-1", "node-2"].map(named::<ClusterNodeName>);
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &local).await;
    let (replica, mut told) = authority.receiving_interconnect("test", &copying).await;
    connect_transports(&transport, &replica);
    transport.replace_live_nodes(&BTreeSet::from([local.clone(), copying.clone()]));
    attach_loopback_cluster_over(&unit.runtime, &local, transport.clone()).await;
    unit.runtime.publish_unit_state_assignment(
        unit.placement.unit_ref(),
        ScheduledStateAssignment {
            checkpoint_lineage: FIRST_HISTORY,
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(local.clone()),
                executors: BTreeSet::from([local]),
                replicas: BTreeSet::from([copying]),
            }),
        },
    );

    unit.save(6, 3, DueSave::ForReplicas).await;
    unit.save(7, 2, DueSave::ForNode).await;
    for (revision, count) in [(8, 2), (9, 1)] {
        unit.save(revision, count, DueSave::Offered).await;
        let received = timeout(WAIT, told.recv())
            .await
            .expect("the replica's node is offered the lifecycle a settled forget waits for")
            .expect("the replica's node listens as long as the test runs");
        let envelope = received.envelope;
        let Envelope::Control(ControlEnvelope::BranchCheckpointsChanged(changed)) = envelope else {
            panic!("the unit's node tells its replica nothing else, found {envelope:?}");
        };
        assert_eq!(changed.lifecycle, unit.placement.to_remote());
        assert_eq!(changed.lifecycle_lineage, FIRST_HISTORY);
        assert_eq!(changed.lifecycle_lsm, Some(revision));
    }
    let lifecycle = unit.runtime.replicated_branch_lifecycle(&unit.placement);
    assert!(!lifecycle.publishes_branch_states());
    replica.shutdown(test_teardown_ceiling()).await;
    transport.shutdown(test_teardown_ceiling()).await;
}

/// A node that has told the unit's replicas of no lifecycle since its process started answers them
/// with none, although a save for forgets left one in its store and its memory.
#[nervix_primitives::test]
async fn a_save_for_forgets_alone_tells_replicas_nothing_where_they_were_told_nothing_before() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    unit.save(7, 2, DueSave::ForNode).await;
    assert_eq!(unit.stored(), SavedLifecycle::expected(7, 2));
    assert_eq!(unit.answer_after(None).await, None);
}

/// The lifecycles a node holds go on into a later history of the unit's owner, the one it keeps for
/// the replicas like the newest one. A replica that asks there gets the first, and the store ends up
/// with the second: were the first stored in the later history, it would outrank the second one,
/// and a crash would bring back the keys whose forget the unit confirmed.
#[nervix_primitives::test]
async fn an_answer_in_a_later_owner_history_never_stores_the_lifecycle_kept_for_the_replicas() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(Executor::default(), Some(&directory));
    unit.save(6, 3, DueSave::ForReplicas).await;
    unit.save(7, 2, DueSave::ForNode).await;
    unit.placement.checkpoint_lineage.store(LATER_HISTORY);
    unit.runtime
        .replicated_branch_lifecycle(&unit.placement)
        .advance_lineage(LATER_HISTORY);

    assert_eq!(
        unit.answer_after(None).await,
        SavedLifecycle::expected_in(LATER_HISTORY, 6, 3)
    );
    let newest = SavedLifecycle::expected_in(LATER_HISTORY, 7, 2);
    assert_eq!(unit.stored(), newest);
    assert_eq!(unit.held(), newest);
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
            None,
            DueSave::ForReplicas,
        );
        let end = timeout(WAIT, save.until_ended())
            .await
            .expect("the save ends");
        assert!(
            matches!(
                end,
                Some(LifecycleSaveEnd::Stored { revision: stored, .. }) if stored == revision
            ),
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
    save.start(
        &unit.runtime,
        unit.placement.clone(),
        7,
        lifecycle_of(2),
        None,
        DueSave::ForReplicas,
    );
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
    assert_eq!(
        executor
            .data_memory()
            .available_bytes(nervix_execution::DataKind::Quiesce),
        free
    );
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
    save.start(
        &unit.runtime,
        unit.placement.clone(),
        7,
        lifecycle_of(2),
        None,
        DueSave::ForReplicas,
    );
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
        matches!(end, Some(LifecycleSaveEnd::Stored { revision: 7, .. })),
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

    let lifecycle = unit.offered_by_the_test();
    let mut save = ClaimedLifecycleSave::default();
    save.start(
        &unit.runtime,
        unit.placement.clone(),
        7,
        lifecycle_of(2),
        None,
        DueSave::Offered,
    );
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
    assert!(
        !asks_for_an_offer(&lifecycle),
        "a save that failed has the replicas offered nothing"
    );
}

/// The bulk class can never admit a lifecycle whose save needs more than the whole class has. Such
/// a save ends at once and says so, instead of a failure that a later attempt could repair, and it
/// stores nothing.
#[nervix_primitives::test]
async fn a_save_that_exceeds_the_whole_bulk_class_says_that_its_lifecycle_is_too_large() {
    const BRANCHES: u64 = 8_000;

    let directory = tempfile::tempdir().expect("the state directory opens");
    let unit = SavingUnit::new(small_quiesce_executor(), Some(&directory));
    let mut save = ClaimedLifecycleSave::default();
    save.start(
        &unit.runtime,
        unit.placement.clone(),
        BRANCHES,
        lifecycle_of(BRANCHES),
        None,
        DueSave::ForReplicas,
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
    save.start(
        &unit.runtime,
        unit.placement.clone(),
        7,
        lifecycle_of(2),
        None,
        DueSave::ForReplicas,
    );
    let end = timeout(WAIT, save.until_ended())
        .await
        .expect("the save ends");
    assert!(
        matches!(
            end,
            Some(LifecycleSaveEnd::Stored {
                revision: 7,
                offered: false
            })
        ),
        "nothing is missing on such a node, found {end:?}"
    );
}
