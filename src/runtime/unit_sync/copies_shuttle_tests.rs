//! A sync's look at a replica's copy of a unit beside the task that makes the copy, an offer from
//! before the sync and the replacement of that task, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The promise of a replica's answer: a replica says that it holds a unit only once its
//!   store has every record the unit's owner had saved, and it always comes to say so, whatever
//!   reaches or replaces the task that copies the unit.
//! - **Depends on.** The production loop of that task and a sync's look at what it holds, an owner
//!   that runs the unit in the same process, and a state store for each of the two servers.
//! - **Must not know.** The connection between two servers, or the statement that asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::CoordinationIdentity;
use nervix_primitives::task;
use shuttle::future::block_on;

use super::*;
use crate::runtime::{
    picked,
    test_fixtures::let_the_raced_work_go_on,
    unit_sync::{
        fixtures::REPLICA,
        shuttle_fixtures::{
            AnsweredUsers, CheckStore, CheckedProcessor, CheckedServer, FIRST_HISTORY, NEVER,
            OwnedUnit, ReplacedCopies, UsersByTenant,
        },
    },
};

const PCT_DEPTH: usize = 3;
const PCT_ITERATIONS: usize = 1_000;
const RANDOM_ITERATIONS: usize = 1_000;

/// The stores of the two servers. Each server has a database of its own.
#[derive(Clone)]
struct Stores {
    owner: CheckStore,
    replica: CheckStore,
}

/// Which tasks of the replica end and begin anew beside the sync.
#[derive(Debug, Clone, Copy)]
enum Replaced {
    /// Every task of the unit, as when the replica takes the unit's assignment anew.
    EveryTask,
    /// Only the one that copies the unit's branches, as when a change gives the unit another
    /// identity in its place.
    BranchCopies,
}

/// The replica holds what the owner of its unit saved once. The owner saves again, for a sync, and
/// the sync follows the replica's copy. An offer the owner made before the sync's changes arrives at
/// any time meanwhile, and so does the replacement of the task that copies.
///
/// The replica says that it holds the unit exactly once its store does. A round that took the
/// earlier offer for the newest one would ask the owner for nothing, and as no later offer follows,
/// the sync would wait for good. So would one that missed the end of a round, or that went on
/// waiting for rounds of a task that has ended.
#[test]
fn shuttle_a_followed_copy_misses_no_round_and_no_replacement() {
    let stores = Stores {
        owner: CheckStore::new(),
        replica: CheckStore::new(),
    };
    let schedule = move || block_on(a_sync_beside_a_replica_that_copies(stores.clone()));
    check_random(schedule.clone(), RANDOM_ITERATIONS);
    check_pct(schedule, PCT_ITERATIONS, PCT_DEPTH);
}

async fn a_sync_beside_a_replica_that_copies(stores: Stores) {
    let OwnedUnit {
        server: owner,
        input,
    } = OwnedUnit::start(&stores.owner, &[REPLICA], None);
    let replica = stores
        .replica
        .server(CheckedProcessor::Deduplicator, REPLICA, NEVER);
    let plan = stores.replica.plan(owner.name.as_str(), &[REPLICA]);
    replica.install(&plan, FIRST_HISTORY);
    replica.copy_branches_of(&owner, UnitCopies::default());
    replica.announce();

    let answered = AnsweredUsers::default();
    input.send("acme", 1, &answered).await;
    let first = saved_for_a_copy(&owner).await;
    until_held(&replica, &first, &answered.by_now()).await;
    // The replica holds everything this offer names.
    let earlier = Offer::by(&owner);
    input.send("acme", 2, &answered).await;
    input.send("beta", 1, &answered).await;
    let newest = saved_for_a_copy(&owner).await;
    let carrier = task::spawn({
        let replica = replica.clone();
        async move {
            let_the_raced_work_go_on().await;
            earlier.reach(&replica);
        }
    });
    let replacement = task::spawn({
        let owner = owner.clone();
        let replica = replica.clone();
        async move {
            let_the_raced_work_go_on().await;
            replace_the_copy(&replica, &owner).await;
        }
    });
    until_held(&replica, &newest, &answered.by_now()).await;

    for raced in [carrier, replacement] {
        task::consume_budget().await;
        raced
            .await
            .assured("a panicking check task fails its Shuttle execution");
    }
    replica.stop().await;
    owner.stop().await;
}

/// Has the unit of `owner` save for a sync, and answers with what the sync then asks a replica of the
/// unit.
async fn saved_for_a_copy(owner: &CheckedServer) -> UnitCopyRequest {
    let saved = owner
        .runtime
        .save_unit(owner.asked(FIRST_HISTORY), |_| {})
        .await
        .expect("the owner's store takes every save");
    let mut marks = saved.marks().clone();
    // A task of its own copies the metric totals, which asks the owner over a connection.
    marks
        .states
        .retain(|mark| mark.state.kind() == RuntimeStateKind::BranchLru);
    UnitCopyRequest {
        coordination: CoordinationIdentity::new(owner.name.clone(), 1, 1),
        domain: owner.domain.clone(),
        unit: owner.unit.clone(),
        durable: false,
        marks,
    }
}

/// Follows the copy `replica` keeps until the replica says that it holds the unit at the marks of
/// `request`, and asserts that its store then has every record of `saved`.
async fn until_held(replica: &CheckedServer, request: &UnitCopyRequest, saved: &UsersByTenant) {
    let (announced, mut held) = watch::channel(false);
    let following = replica
        .runtime
        .follow_unit_copy(&replica.name, request, |status| {
            if status == UnitCopyStatus::Held {
                replica.assert_stores(saved);
                announced.send_replace(true);
            }
        });
    nervix_primitives::select! {
        biased;
        ended = following => {
            let Err(error) = ended;
            panic!("the replica gave its copy up: {error:#}");
        }
        held = held.wait_for(|held| *held) => {
            held.assured("the replica announces its copy for as long as it is asked");
        }
    }
}

/// Ends the task that copies the unit's branches to `replica`, and starts another one from `owner`.
async fn replace_the_copy(replica: &CheckedServer, owner: &CheckedServer) {
    let copies = match picked(&[Replaced::EveryTask, Replaced::BranchCopies]) {
        Replaced::EveryTask => {
            replica.take_placement().abort().await;
            UnitCopies::default()
        }
        Replaced::BranchCopies => {
            let ReplacedCopies { task, copies } = replica.take_branch_copies();
            task.abort();
            task.await
                .expect_err("the task copies until the replica stops");
            copies.forget_branches();
            copies
        }
    };
    replica.copy_branches_of(owner, copies);
    replica.announce();
}

/// What an owner offered a replica of what changed among its unit's branches.
struct Offer {
    list: Option<CheckpointRevision>,
    catalog: BranchCheckpointCursor,
}

impl Offer {
    /// What `owner` offers now.
    fn by(owner: &CheckedServer) -> Self {
        Self {
            list: owner.list_revision(),
            catalog: owner.branch_list().catalog().cursor(),
        }
    }

    /// Reaches `replica`, whose task it wakes.
    fn reach(self, replica: &CheckedServer) {
        replica
            .branch_list()
            .announce_branches_changed(self.list, self.catalog);
    }
}
