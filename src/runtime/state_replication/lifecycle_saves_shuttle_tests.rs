//! A unit's save of its lifecycle beside the installation of a later owner history, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants of a save, of an offer and of a later history of the same
//!   owner: the node ends up holding the saved lifecycle in the later history and offering it
//!   there, and an offer made there finds the unit's assignment in it. A restore that waits for a
//!   lifecycle is woken by a save only once it can read what was saved.
//! - **Depends on.** The production save, the production installation of owner histories and the
//!   server Shuttle runner.
//! - **Must not know.** What a lifecycle names, branch tasks, the interconnect or stable storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_checkpoint_replication::AnnouncerStep;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    CheckpointRevision, ClusterNodeName, ClusterSchedule, DomainNodeRef, ModelKind, ModelName, Unit,
};

use super::*;
use crate::{
    registry::PlannedClusterRevision,
    runtime::{
        RuntimeStateKind,
        test_fixtures::{domain, install_unpaced_test_domain, named, scheduled_single_partition},
    },
};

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

    /// Saves lifecycle `number`, as the unit's run does.
    fn save(&self, number: u64) {
        let formed = PersistedRuntimeStateEntry {
            lineage: self.placement.checkpoint_lineage.current(),
            lsm: number,
            payload: Vec::new(),
        };
        self.runtime
            .persist_branch_lru_snapshot(self.placement.clone(), formed)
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

        let lifecycle = unit.lifecycle();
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
        assert_eq!(announcer.lineage(), Some(LATER_HISTORY));
        assert_eq!(
            announcer.next(&BTreeSet::from([replica.clone()])),
            AnnouncerStep::Offer {
                revision: SAVED,
                lagging: BTreeSet::from([replica]),
            }
        );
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
                if let Some(announcer) = lifecycle.replication().offer(SAVED)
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
