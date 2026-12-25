//! The stored copies of a stateful inferencer branch beside everything that asks for them and
//! replaces them, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants between a branch that publishes after every batch and the
//!   nodes that copy it. A replica is told of a copy as new as its own question, and can fetch that
//!   copy while the branch goes on, whatever the other replica asks for, the periodic write stores
//!   and an ownership move captures meanwhile, and also when another node leaves in the middle of
//!   its answer. A copy is always one whole generation, a move carries the branch's last one, and
//!   the store keeps no copy that no replica still has to fetch.
//! - **Depends on.** One owned branch of the fixture, the state store its schedules share, and the
//!   Shuttle runner of the model harness.
//! - **Must not know.** Model runs, the interconnect, or how the store lays a copy out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use fjall::Database;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ModelKind, ModelName};
use nervix_primitives::task::{spawn, yield_now};

use super::fixture::{CopySize, DOMAIN, INFERENCER, NumberedGenerations, OwnedInference, REPLICAS};
use crate::runtime::{
    RuntimeStateKind,
    test_fixtures::{domain, named},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
/// The batches of one schedule: one before the replicas ask, and two that can fall anywhere between
/// a question, its answer, its fetch and the other replica's.
const BATCHES: u8 = 3;
/// Copies in pieces, so the branch can go on while one is half read and the store can only reclaim
/// a replaced one that nothing holds.
const SIZE: CopySize = CopySize::InPieces;

/// Explore `invariant` over a branch that starts as new in each schedule and one state store for
/// all of them. The store opens outside the model, and each schedule leaves it empty: a copy found
/// by the next one would add steps that its second run doesn't take.
fn check_a_branch<F>(invariant: fn(OwnedInference) -> F)
where
    F: Future<Output = ()> + 'static,
{
    let directory = tempfile::tempdir().assured("the state directory opens");
    let database = Database::builder(directory.path())
        .open()
        .assured("a new state directory opens");
    check_interleavings(move || {
        shuttle::future::block_on(async {
            let generations = NumberedGenerations::after(BATCHES, SIZE);
            let branch = OwnedInference::start(database.clone(), generations).await;
            let ended = branch.clone();
            invariant(branch).await;
            // A written checkpoint is offered to the replicas by a task of the runtime. A node that
            // stops ends those tasks and waits for them, and so does every schedule.
            ended.runtime.inner.state_replication_tasks.close();
            ended.runtime.inner.state_replication_tasks.wait().await;
            ended
                .store()
                .purge_entity(
                    &domain(DOMAIN),
                    RuntimeStateKind::Inferencer,
                    ModelKind::Inferencer,
                    named::<ModelName>(INFERENCER),
                )
                .assured("the state store takes every write of the check");
            // The purge leaves the chunks of the last copy to the next sweep.
            assert_eq!(
                ended.chunks_kept(),
                0,
                "a schedule leaves a stored copy to the next one"
            );
        });
    });
}

/// Ask for the branch's state as `replica` does, and fetch what it was told of.
async fn collect_a_copy(branch: OwnedInference, replica: &'static str) {
    let published = branch.state.generations.load().revision;
    let described = branch
        .describe(replica, None)
        .await
        .assured("the branch published before the replica asked");
    assert!(
        described.lsm >= published,
        "{replica} asked at revision {published} and was told of revision {}",
        described.lsm
    );
    yield_now().await;
    assert!(
        branch.fetch(replica, &described).await,
        "{replica} is refused revision {}, which it was told of",
        described.lsm
    );
}

/// Both replicas ask and fetch while the branch takes two more batches and its periodic write runs.
/// Whichever of them replaces the stored copy, neither replica loses the one it is about to fetch,
/// and once both have theirs the store keeps the selected copy alone.
async fn replicas_beside_a_branch_that_goes_on(branch: OwnedInference) {
    branch.take_batch(1);
    let mut copying = Vec::with_capacity(REPLICAS.len());
    for replica in REPLICAS {
        copying.push(spawn(collect_a_copy(branch.clone(), replica)));
    }
    let periodic = spawn({
        let branch = branch.clone();
        async move { branch.save().await }
    });
    for batch in 2..=BATCHES {
        branch.take_batch(batch);
        yield_now().await;
    }
    for replica in copying {
        replica.await.assured(MODEL_TASK_JOINS);
    }
    periodic.await.assured(MODEL_TASK_JOINS);
    assert_eq!(
        branch.chunks_kept(),
        SIZE.selected_chunks(),
        "a replaced copy stays on the disk after its replica fetched it"
    );
}

#[test]
fn shuttle_replicas_fetch_the_copy_they_were_told_of_while_the_branch_goes_on() {
    check_a_branch(replicas_beside_a_branch_that_goes_on);
}

/// The branch's unit is handed over while one replica asks and fetches and another leaves in the
/// middle of its answer. The move carries the branch's last batch, the replica gets its copy, and
/// the one that left takes nothing from either: once it asks again, nothing is kept of the copy it
/// was told of before.
async fn an_ownership_move_beside_a_replica_that_leaves(branch: OwnedInference) {
    let [staying, returning] = REPLICAS;
    branch.take_batch(1);
    let copying = spawn(collect_a_copy(branch.clone(), staying));
    let leaving = spawn({
        let branch = branch.clone();
        async move {
            branch.describe(returning, None).await;
        }
    });
    for batch in 2..=BATCHES {
        branch.take_batch(batch);
        yield_now().await;
        leaving.abort();
    }
    let carried = branch.hand_over().await;
    assert_eq!(
        carried.lsm,
        u64::from(BATCHES),
        "the next owner starts from a generation the branch had already gone past"
    );
    copying.await.assured(MODEL_TASK_JOINS);

    collect_a_copy(branch.clone(), returning).await;
    assert_eq!(
        branch.chunks_kept(),
        SIZE.selected_chunks(),
        "the store keeps a copy for a node that left before it was told of one"
    );
}

#[test]
fn shuttle_an_ownership_move_and_a_node_that_leaves_take_no_described_copy_away() {
    check_a_branch(an_ownership_move_beside_a_replica_that_leaves);
}
