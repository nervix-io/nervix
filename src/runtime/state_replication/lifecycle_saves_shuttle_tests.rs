//! A unit's save of its lifecycle beside the installation of a later owner history, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants of a save, of an offer and of a later history of the same
//!   owner: the node ends up holding the saved lifecycle in the later history and offering it
//!   there, also where the save runs beside the unit's loop for a forget that waits for the
//!   replicas, an offer made there finds the unit's assignment in it, and the store keeps the saved
//!   lifecycle whatever a replica's question has it keep at the same time. A restore that waits for
//!   a lifecycle is woken by a save only once it can read what was saved.
//! - **Depends on.** The production save, the production installation of owner histories and the
//!   server Shuttle runner.
//! - **Must not know.** What a lifecycle names, branch tasks, the interconnect or the database that
//!   keeps a lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_checkpoint_replication::AnnouncerStep;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ClusterNodeName, ClusterSchedule, DomainNodeRef, ModelKind, ModelName, Unit};
use nervix_primitives::sync::blocking::Mutex;

use super::*;
use crate::{
    registry::PlannedClusterRevision,
    runtime::{
        RuntimeStateKind,
        claimed_lifecycle::DueSave,
        test_fixtures::{domain, install_unpaced_test_domain, named, scheduled_single_partition},
    },
};

const MODEL_TASK_JOINS: &str = "a model task panic fails the whole execution";

/// The owner history the unit's run begins in.
const FIRST_HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// The history the same owner goes on in.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// The node that owns the unit in both histories.
const OWNER: &str = "node-1";

/// A node that keeps a copy for the owner.
const REPLICA: &str = "node-2";

/// The number of the lifecycle that is saved as the later history begins.
const SAVED: u64 = 7;

/// A unit this node owns since [`FIRST_HISTORY`], of which it holds no lifecycle yet.
#[derive(Clone)]
struct OwnedUnit {
    runtime: Runtime,
    schedule: Arc<PlannedClusterRevision>,
    unit: DomainNodeUnitRef,
    placement: RuntimeStatePlacement,
}

impl OwnedUnit {
    fn new() -> Self {
        let runtime = Runtime::new();
        let domain = domain("saved");
        install_unpaced_test_domain(&runtime, &domain);
        let schedule =
            PlannedClusterRevision::of(&ClusterSchedule::from_iter([scheduled_single_partition(
                &domain, OWNER,
            )]))
            .expect("the schedule of the parametrizer is complete");
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
            ),
            Unit::SINGLE,
        );
        runtime.install_checkpoint_lineages(
            &BTreeMap::from([(unit.clone(), FIRST_HISTORY)]),
            &schedule,
            &named(OWNER),
        );
        let revision = &schedule
            .domains
            .get(&domain)
            .expect("the schedule holds the fixture's domain")
            .revision;
        runtime.install_state_identities(revision);
        let placement = runtime
            .run_state_placement_for_unit(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
                Unit::SINGLE,
                None,
            )
            .expect("the installed schedule places the unit's lifecycle");
        Self {
            runtime,
            schedule: Arc::new(schedule),
            unit,
            placement,
        }
    }

    /// Makes this node learn that the unit's owner goes on in [`LATER_HISTORY`].
    fn begin_later_history(&self) {
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(self.unit.clone(), LATER_HISTORY)]),
            &self.schedule,
            &named(OWNER),
        );
    }

    /// Lifecycle `number` as the unit's run forms it now.
    fn formed(&self, number: u64) -> PersistedRuntimeStateEntry {
        PersistedRuntimeStateEntry {
            lineage: self.placement.checkpoint_lineage.current(),
            lsm: number,
            payload: Vec::new(),
        }
    }

    /// Saves lifecycle `number`, as the unit's run does.
    fn save(&self, number: u64) {
        self.runtime
            .persist_branch_lru_snapshot(self.placement.clone(), self.formed(number))
            .expect("no other owner's lifecycle stands in the way of the save");
    }

    /// The number of the lifecycle a restore of the unit reads on this node now, if there is one.
    fn restorable(&self) -> Option<u64> {
        self.runtime
            .restorable_branch_lru_snapshot(&self.placement)
            .expect("the node reads the lifecycles it holds")
            .map(|lifecycle| lifecycle.lsm())
    }

    fn lifecycle(&self) -> Arc<ReplicatedBranchLifecycle> {
        self.runtime
            .branch_lifecycle(&self.placement)
            .expect("the unit's save published the route of its lifecycle")
    }

    /// Ends every announcer the node started, so that none is left to answer for a later one.
    async fn end_announcers(&self) {
        self.runtime.inner.state_replication_tasks.close();
        self.runtime.inner.state_replication_tasks.wait().await;
    }

    /// Asserts that the node holds lifecycle [`SAVED`] in the later history, and offers it there to
    /// a replica that takes offers.
    fn assert_offered_in_the_later_history(&self) {
        let lifecycle = self.lifecycle();
        let held = lifecycle
            .latest()
            .expect("the node holds the lifecycle its unit saved");
        assert_eq!(
            held.revision(),
            CheckpointRevision::new(LATER_HISTORY, SAVED),
            "the node holds the saved lifecycle in the later history"
        );
        let replica = named::<ClusterNodeName>(REPLICA);
        let mut announcer = lifecycle
            .replication()
            .offer_again(&replica)
            .expect("the node offered the saved lifecycle in the later history");
        assert_eq!(announcer.replica(), &replica);
        assert_eq!(announcer.lineage(), Some(LATER_HISTORY));
        assert_eq!(
            announcer.next(|| true),
            AnnouncerStep::Offer { revision: SAVED }
        );
    }
}

/// What the node holds of the unit as the later history begins.
#[derive(Clone, Copy)]
enum HeldBefore {
    /// Nothing, so there is no lifecycle and no route yet that could be taken along.
    Nothing,
    AnEarlierLifecycle,
}

/// A unit saves a lifecycle while its node installs a later history of the same owner. Whichever
/// comes first, the node ends up holding the lifecycle in the later history and offering it there.
/// Were it held in the earlier one, the replicas would skip it. Were it offered in the earlier one
/// alone, no replica would hear of it before the unit has something else to save, and without a
/// route in the later history they would not hear of that either.
fn a_lifecycle_saved_as_a_later_owner_history_begins(held_before: HeldBefore) {
    shuttle::future::block_on(async move {
        let unit = OwnedUnit::new();
        if let HeldBefore::AnEarlierLifecycle = held_before {
            unit.save(SAVED - 1);
        }
        let saving = nervix_primitives::task::spawn({
            let unit = unit.clone();
            async move { unit.save(SAVED) }
        });
        unit.begin_later_history();
        saving
            .await
            .assured("a model task panic fails the whole execution");
        unit.end_announcers().await;
        unit.assert_offered_in_the_later_history();
    });
}

/// An announcer ends without a word when the unit's assignment names another history than the one
/// it offers in, and nothing starts another. So an offer made in the later history has to find the
/// assignment in it already.
fn an_offer_made_as_a_later_owner_history_begins() {
    shuttle::future::block_on(async {
        let unit = OwnedUnit::new();
        unit.save(SAVED - 1);
        unit.end_announcers().await;
        let offering = nervix_primitives::task::spawn({
            let unit = unit.clone();
            async move {
                let route = unit
                    .runtime
                    .inner
                    .state_replication_routing
                    .resolve(&unit.placement)
                    .expect("the unit's save published the route of its lifecycle");
                let lifecycle = unit.lifecycle();
                let replica = named::<ClusterNodeName>(REPLICA);
                if let Some(announcer) = lifecycle
                    .replication()
                    .offer(SAVED, || BTreeSet::from([replica]))
                    .pop()
                    && announcer.lineage() == Some(LATER_HISTORY)
                {
                    assert_eq!(
                        route.checkpoint_lineage(),
                        Some(LATER_HISTORY),
                        "an offer made in the later history finds the assignment in it"
                    );
                }
            }
        });
        unit.begin_later_history();
        offering
            .await
            .assured("a model task panic fails the whole execution");
    });
}

/// A restore that finds no lifecycle for the branches it took over waits for one, and nothing but
/// the node's announcement wakes it. It subscribes before it reads, so it either reads the lifecycle
/// the unit saves meanwhile, or is woken by the announcement and reads it then. Were the lifecycle
/// announced before the node holds it, the restore could wake, read nothing and wait for good.
fn a_lifecycle_saved_beside_a_restore_that_waits_for_one() {
    shuttle::future::block_on(async {
        let unit = OwnedUnit::new();
        let saving = nervix_primitives::task::spawn({
            let unit = unit.clone();
            async move { unit.save(SAVED) }
        });
        let mut installs = unit.runtime.branch_lifecycle_installs();
        let mut restorable = unit.restorable();
        if restorable.is_none() {
            installs
                .changed()
                .await
                .expect("the runtime that announces lives as long as the model");
            restorable = unit.restorable();
        }
        assert_eq!(
            restorable,
            Some(SAVED),
            "a woken restore reads the lifecycle its unit saved"
        );
        saving
            .await
            .assured("a model task panic fails the whole execution");
        unit.end_announcers().await;
    });
}

/// What survives a crash of the modeled node of one unit's lifecycle. Like the node's store, it
/// never lets a lifecycle give way to one of an earlier revision.
#[derive(Default)]
struct ModelStore {
    kept: Mutex<Option<CheckpointRevision>>,
}

impl ModelStore {
    fn kept(&self) -> CheckpointRevision {
        (*self.kept.lock()).assured("the model stores a lifecycle before its tasks start")
    }
}

impl LifecycleStore for ModelStore {
    fn kept_revision(
        &self,
        _placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<CheckpointRevision>, RuntimePersistenceError> {
        Ok(*self.kept.lock())
    }

    fn keep(
        &self,
        _placement: &RuntimeStatePlacement,
        lifecycle: &PersistedRuntimeStateEntry,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let mut kept = self.kept.lock();
        if kept.is_some_and(|kept| kept > lifecycle.revision()) {
            return Ok(false);
        }
        *kept = Some(lifecycle.revision());
        Ok(true)
    }
}

/// Which of a unit's own saves stores a lifecycle.
#[derive(Debug, Clone, Copy)]
enum StoringSave {
    /// The unit's loop saves its branches as they are now.
    OfTheLoop,
    /// A save beside the loop, which holds the lifecycle before it stores it, and tells the
    /// replicas of it afterwards where a forget waits for them.
    BesideTheLoop(DueSave),
}

impl StoringSave {
    const ALL: [Self; 3] = [
        Self::OfTheLoop,
        Self::BesideTheLoop(DueSave::ForNode),
        Self::BesideTheLoop(DueSave::Announced),
    ];

    /// Saves lifecycle [`SAVED`] of `unit` in `store`.
    fn store(
        self,
        unit: &OwnedUnit,
        store: &ModelStore,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        let placement = &unit.placement;
        let formed = unit.formed(SAVED);
        match self {
            Self::OfTheLoop => {
                unit.runtime
                    .save_branch_lru_snapshot(Some(store), placement.clone(), formed)
            }
            Self::BesideTheLoop(due) => {
                let lifecycle = unit.lifecycle();
                let saved = StdArc::new(BranchLifecycleCheckpoint::new(formed));
                lifecycle.install_own(&saved, &placement.checkpoint_lineage, due.reach());
                let written = store
                    .keep(placement, saved.snapshot())
                    .change_context(BranchLruSnapshotError::Persist { lsm: SAVED })?;
                settle_stored_lifecycle(store, placement, &lifecycle, saved.revision(), written)?;
                if due == DueSave::Announced {
                    unit.runtime
                        .announce_checkpoint(placement, lifecycle.replication(), SAVED);
                }
                Ok(())
            }
        }
    }
}

/// A unit saves its lifecycle without a key it forgot, while a later history of the same owner
/// begins and its node answers a replica. The lifecycle held before still names the key, and it goes
/// on into the later history until the saved one takes its place. An answer that has just read it
/// there stores it, because the store holds nothing of the later history yet. The saved one, stored
/// in the earlier history, would give way to it, and a crash would bring the key back after its
/// forget was confirmed. So once a save has ended, the store keeps what was saved, whatever else it
/// is asked to keep.
///
/// The later history begins with the two steps of its installation that a save can meet: the unit's
/// placement names it, and then the held lifecycles go on into it. The answer follows at once. Put
/// into the complete installation, which the checks above run, these steps lie so far apart that
/// hardly any schedule fits them all into the short while a save leaves them.
fn a_lifecycle_stored_as_a_later_owner_history_begins(save: StoringSave) {
    shuttle::future::block_on(async move {
        let unit = OwnedUnit::new();
        let store = Arc::new(ModelStore::default());
        unit.runtime
            .save_branch_lru_snapshot(
                Some(&*store),
                unit.placement.clone(),
                unit.formed(SAVED - 1),
            )
            .expect("nothing stands in the way of the unit's first save");
        let lifecycle = unit.lifecycle();

        let saving = nervix_primitives::task::spawn({
            let unit = unit.clone();
            let store = Arc::clone(&store);
            async move {
                let ended = save.store(&unit, &store);
                if ended.is_ok() {
                    assert_eq!(
                        store.kept().lsm,
                        SAVED,
                        "{save:?} ended while a crash would bring the lifecycle before it back"
                    );
                }
                ended
            }
        });
        unit.placement.checkpoint_lineage.store(LATER_HISTORY);
        lifecycle.advance_lineage(LATER_HISTORY);
        // What a replica's question has the node do where its store is behind.
        let held = lifecycle
            .held()
            .assured("the node holds the unit's first lifecycle");
        if store.kept() < held.newest.revision() {
            store
                .keep(&unit.placement, held.newest.snapshot())
                .assured("the modeled store takes every write");
        }
        let ended = saving.await.assured(MODEL_TASK_JOINS);
        unit.end_announcers().await;

        match ended {
            Ok(()) => assert_eq!(
                store.kept().lsm,
                SAVED,
                "the store let the lifecycle {save:?} saved give way to the one before it"
            ),
            // The unit's loop learns that the store refused its lifecycle, and saves it again.
            Err(error) => assert!(
                matches!(save, StoringSave::OfTheLoop),
                "a save beside the loop goes on into the later history, found {error:?}"
            ),
        }
    });
}

/// A forget that settles a claim is confirmed once the unit's replicas have the lifecycle that a
/// save beside the loop stored for it, in the history the unit is in by then. An offer ends with the
/// history it was made in. So whichever comes first, the save's word to the replicas or the later
/// history, the lifecycle has to be on offer in the later one. Otherwise no replica would hear of it
/// before the unit's next regular save, and the forget would wait for that long.
fn a_lifecycle_announced_beside_the_loop_as_a_later_owner_history_begins() {
    shuttle::future::block_on(async {
        let unit = OwnedUnit::new();
        let store = Arc::new(ModelStore::default());
        unit.runtime
            .save_branch_lru_snapshot(
                Some(&*store),
                unit.placement.clone(),
                unit.formed(SAVED - 1),
            )
            .expect("nothing stands in the way of the unit's first save");
        let saving = nervix_primitives::task::spawn({
            let unit = unit.clone();
            let store = Arc::clone(&store);
            async move {
                StoringSave::BesideTheLoop(DueSave::Announced)
                    .store(&unit, &store)
                    .expect("no other owner's lifecycle stands in the way of the save");
            }
        });
        unit.begin_later_history();
        saving.await.assured(MODEL_TASK_JOINS);
        unit.end_announcers().await;
        unit.assert_offered_in_the_later_history();
    });
}

#[test]
fn shuttle_a_lifecycle_announced_beside_the_loop_as_a_later_owner_history_begins_is_offered_in_it()
{
    check_interleavings(a_lifecycle_announced_beside_the_loop_as_a_later_owner_history_begins);
}

#[test]
fn shuttle_a_lifecycle_stored_as_a_later_owner_history_begins_is_the_one_the_store_keeps() {
    for save in StoringSave::ALL {
        check_interleavings(move || a_lifecycle_stored_as_a_later_owner_history_begins(save));
    }
}

#[test]
fn shuttle_a_first_lifecycle_saved_as_a_later_owner_history_begins_is_held_and_offered_in_it() {
    check_interleavings(|| a_lifecycle_saved_as_a_later_owner_history_begins(HeldBefore::Nothing));
}

#[test]
fn shuttle_a_lifecycle_saved_as_a_later_owner_history_begins_is_held_and_offered_in_it() {
    check_interleavings(|| {
        a_lifecycle_saved_as_a_later_owner_history_begins(HeldBefore::AnEarlierLifecycle);
    });
}

#[test]
fn shuttle_an_offer_made_as_a_later_owner_history_begins_finds_its_assignment_in_it() {
    check_interleavings(an_offer_made_as_a_later_owner_history_begins);
}

#[test]
fn shuttle_a_lifecycle_is_announced_to_a_waiting_restore_once_it_can_be_read() {
    check_interleavings(a_lifecycle_saved_beside_a_restore_that_waits_for_one);
}
