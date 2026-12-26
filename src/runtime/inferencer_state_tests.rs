//! What a stateful inferencer branch starts from, what its replicas are told of, and what they can
//! still fetch while the branch goes on.
//!
//! Layer: test harness.
//! - **Owns.** The guarantees of a copy a replica was told of: it stays readable through every
//!   later write of the branch until the replica fetched it, asked again or left the schedule, the
//!   store keeps one replaced copy for each replica and no more, and a copy a question stored is
//!   announced without being written again. Also which stored copies a branch goes on from, by the
//!   revision each was published at and the one it is stored under.
//! - **Depends on.** One owned branch of the fixture, over a state store in a directory of its own.
//! - **Must not know.** Model runs, the interconnect, or how the store lays a copy out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use fjall::Database;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::CheckpointRevision;
use tempfile::TempDir;

use super::{
    RuntimePersistenceError,
    fixture::{BranchOwner, CopySize, NumberedGenerations, OwnedInference, REPLICAS},
};
use crate::inferencer_state_snapshot::SnapshotError;

const BATCHES: u8 = 4;
const FIRST: &str = REPLICAS[0];
const SECOND: &str = REPLICAS[1];

fn state_directory() -> TempDir {
    tempfile::tempdir().assured("the state directory opens")
}

fn state_database(directory: &TempDir) -> Database {
    Database::builder(directory.path())
        .open()
        .assured("a new state directory opens")
}

/// A branch that starts as new over a store in `directory`.
async fn started(directory: &TempDir, size: CopySize) -> OwnedInference {
    let generations = NumberedGenerations::after(BATCHES, size);
    OwnedInference::start(state_database(directory), generations).await
}

/// A branch that comes back to a unit which still stores a state of it can be stored there under a
/// later revision than the one it was published at. It goes on with the tensors it brought, and
/// from the revision the unit stores them under, so what it publishes next takes their place.
#[nervix_primitives::test]
async fn a_branch_goes_on_from_a_copy_stored_under_a_later_revision_than_its_own() {
    for size in CopySize::ALL {
        let directory = state_directory();
        let generations = NumberedGenerations::after(BATCHES, size);
        let owner = BranchOwner::over(state_database(&directory));
        owner.store_copy(&generations, 2, 51);
        let branch = owner
            .run(generations)
            .await
            .assured("the copy was published before the revision it is stored under");
        branch.assert_carries(2);
        assert_eq!(branch.publish_batch(3), 52);
        branch.assert_carries(3);
        assert_eq!(branch.save().await, Some(52));
        assert_eq!(branch.stored(), Some(52));
    }
}

/// No unit stores a copy under an earlier revision than the one it was published at. A branch that
/// started from such a copy would publish revisions again that its replicas hold already.
#[nervix_primitives::test]
async fn a_copy_stored_under_an_earlier_revision_than_its_own_is_refused() {
    let directory = state_directory();
    let generations = NumberedGenerations::after(BATCHES, CopySize::Whole);
    let owner = BranchOwner::over(state_database(&directory));
    owner.store_copy(&generations, 3, 2);
    let refusal = match owner.run(generations).await {
        Ok(_) => panic!("the branch started from a copy of a later revision"),
        Err(refusal) => refusal,
    };
    assert!(matches!(
        refusal.current_context(),
        RuntimePersistenceError::InferencerSnapshot
    ));
    assert!(matches!(
        refusal.downcast_ref::<SnapshotError>(),
        Some(SnapshotError::Revision {
            published: 3,
            stored_under: 2
        })
    ));
}

/// The branch takes a batch between the questions of its two replicas, so each is told of another
/// copy. Each still fetches its own, whichever comes first, and the store keeps the replaced copy
/// only until then.
#[nervix_primitives::test]
async fn each_replica_fetches_the_copy_it_was_told_of_after_the_branch_went_on() {
    for size in CopySize::ALL {
        for order in [[FIRST, SECOND], [SECOND, FIRST]] {
            let directory = state_directory();
            let branch = started(&directory, size).await;
            branch.take_batch(1);
            let earlier = branch
                .describe(FIRST, None)
                .await
                .assured("the branch has published");
            branch.take_batch(2);
            let later = branch
                .describe(SECOND, None)
                .await
                .assured("the branch has published");
            assert_eq!((earlier.lsm, later.lsm), (1, 2));
            assert_eq!(
                branch.chunks_kept(),
                size.selected_chunks() + size.kept_chunks()
            );
            for replica in order {
                let described = if replica == FIRST { &earlier } else { &later };
                assert!(
                    branch.fetch(replica, described).await,
                    "{replica} is refused the {size:?} copy it was told of"
                );
            }
            assert_eq!(
                branch.chunks_kept(),
                size.selected_chunks(),
                "a replaced copy stays on the disk after its replica fetched it"
            );
        }
    }
}

/// Replicas that ask while the branch rests are told of the one copy the first question stored.
/// Nothing is kept beside it, and each fetches it.
#[nervix_primitives::test]
async fn replicas_that_ask_between_two_batches_share_one_copy() {
    for size in CopySize::ALL {
        let directory = state_directory();
        let branch = started(&directory, size).await;
        branch.take_batch(1);
        let first = branch
            .describe(FIRST, None)
            .await
            .assured("the branch has published");
        let second = branch
            .describe(SECOND, None)
            .await
            .assured("the branch has published");
        assert_eq!(first, second);
        assert_eq!(branch.chunks_kept(), size.selected_chunks());
        assert!(branch.fetch(FIRST, &first).await);
        assert!(branch.fetch(SECOND, &second).await);
    }
}

/// However often the branch's stored copy is replaced, the store keeps the one copy each replica
/// was told of last, and gives up the one a replica was told of before.
#[nervix_primitives::test]
async fn the_store_keeps_one_replaced_copy_for_each_replica() {
    for size in CopySize::ALL {
        let directory = state_directory();
        let branch = started(&directory, size).await;
        branch.take_batch(1);
        let earliest = branch
            .describe(FIRST, None)
            .await
            .assured("the branch has published");
        branch.take_batch(2);
        let given_up = branch
            .describe(SECOND, None)
            .await
            .assured("the branch has published");
        branch.take_batch(3);
        let later = branch
            .describe(SECOND, None)
            .await
            .assured("the branch has published");
        branch.take_batch(4);
        assert_eq!(branch.save().await, Some(4));
        assert_eq!(
            [earliest.lsm, given_up.lsm, later.lsm],
            [1, 2, 3],
            "each question after a batch is told of a new copy"
        );
        assert_eq!(
            branch.chunks_kept(),
            size.selected_chunks() + 2 * size.kept_chunks()
        );

        assert!(
            !branch.fetch(SECOND, &given_up).await,
            "a replica that asked again is still kept its former copy"
        );
        assert!(
            !branch.fetch(SECOND, &earliest).await,
            "a replica is sent the copy kept for another one"
        );
        assert!(branch.fetch(SECOND, &later).await);
        assert!(branch.fetch(FIRST, &earliest).await);
        assert_eq!(branch.chunks_kept(), size.selected_chunks());
    }
}

/// The periodic write and the capture of an ownership move replace the stored copy as a replica's
/// question does, and leave a replica what it was told of. The move carries the branch's last
/// batch.
#[nervix_primitives::test]
async fn no_other_write_of_the_branch_takes_a_described_copy_away() {
    for size in CopySize::ALL {
        let directory = state_directory();
        let branch = started(&directory, size).await;
        branch.take_batch(1);
        let before_the_save = branch
            .describe(FIRST, None)
            .await
            .assured("the branch has published");
        branch.take_batch(2);
        assert_eq!(branch.save().await, Some(2));
        assert_eq!(branch.stored(), Some(2));
        let before_the_move = branch
            .describe(SECOND, None)
            .await
            .assured("the branch has published");
        assert_eq!((before_the_save.lsm, before_the_move.lsm), (1, 2));
        branch.take_batch(3);
        assert_eq!(branch.hand_over().await.lsm, 3);

        assert!(branch.fetch(FIRST, &before_the_save).await);
        assert!(branch.fetch(SECOND, &before_the_move).await);
        assert_eq!(branch.chunks_kept(), size.selected_chunks());
    }
}

/// A copy that a replica's question stored isn't recorded as saved until the periodic write finds
/// it on the disk. That write then offers it to the replicas, so one whose fetch was lost asks
/// again, and doesn't write it twice.
#[nervix_primitives::test]
async fn the_periodic_write_announces_a_copy_a_question_stored_without_writing_it_again() {
    let directory = state_directory();
    let database = state_database(&directory);
    let generations = NumberedGenerations::after(BATCHES, CopySize::InPieces);
    let branch = OwnedInference::start(database.clone(), generations).await;
    branch.take_batch(1);
    branch
        .describe(FIRST, None)
        .await
        .assured("the branch has published");
    assert_eq!(branch.stored(), Some(1));
    assert!(
        branch.state.generations.holds_unsaved_publication(),
        "the snapshot task has nothing left to announce"
    );

    let last_write = database.visible_seqno();
    assert_eq!(branch.save().await, Some(1));
    assert_eq!(
        database.visible_seqno(),
        last_write,
        "the periodic write stored the copy once more"
    );
    assert!(!branch.state.generations.holds_unsaved_publication());
    assert_eq!(branch.save().await, None, "one copy is announced once");
}

/// A replica that holds everything the branch has published is told of nothing, and the copy kept
/// for its question before is given up.
#[nervix_primitives::test]
async fn a_replica_that_holds_the_newest_generation_is_told_of_nothing() {
    for size in CopySize::ALL {
        let directory = state_directory();
        let branch = started(&directory, size).await;
        branch.take_batch(1);
        let described = branch
            .describe(FIRST, None)
            .await
            .assured("the branch has published");
        branch.take_batch(2);
        assert_eq!(branch.save().await, Some(2));
        assert_eq!(
            branch.chunks_kept(),
            size.selected_chunks() + size.kept_chunks()
        );

        let newest = CheckpointRevision::new(described.lineage, 2);
        assert!(branch.describe(FIRST, Some(newest)).await.is_none());
        assert_eq!(branch.chunks_kept(), size.selected_chunks());
    }
}

/// A node the schedule no longer names as a replica may never fetch or ask again, so the next write
/// of the branch keeps nothing for it.
#[nervix_primitives::test]
async fn a_node_that_is_no_longer_a_replica_is_kept_no_copy() {
    for size in CopySize::ALL {
        let directory = state_directory();
        let branch = started(&directory, size).await;
        branch.take_batch(1);
        let described = branch
            .describe(FIRST, None)
            .await
            .assured("the branch has published");
        branch.assign_replicas(&[SECOND]);
        branch.take_batch(2);
        let later = branch
            .describe(SECOND, None)
            .await
            .assured("the branch has published");
        assert!(!branch.fetch(FIRST, &described).await);
        assert_eq!(branch.chunks_kept(), size.selected_chunks());
        assert!(branch.fetch(SECOND, &later).await);
    }
}

/// A unit that takes a branch over can keep its copy under a greater revision than the one the copy
/// states. The branch goes on from the copy's tensors under the revision its unit gave the copy. No
/// copy states a revision after the one it is kept under, so one that does is refused.
#[nervix_primitives::test]
async fn a_branch_goes_on_from_the_revision_its_copy_is_kept_under() {
    let directory = state_directory();
    let branch = started(&directory, CopySize::Whole).await;

    let taken_over = branch
        .restored_under(2, 51)
        .await
        .assured("a copy opens under a greater revision than its own");
    assert_eq!(branch.published_batch(&taken_over, 2), 51);

    let refused = branch.restored_under(2, 1).await;
    assert!(
        refused.is_err(),
        "a copy opened under a smaller revision than its own"
    );
}

/// A backup states the revision a copy is kept under, as it does for a branch that runs.
#[nervix_primitives::test]
async fn a_backup_takes_a_copy_under_the_revision_it_is_kept_under() {
    let directory = state_directory();
    let branch = started(&directory, CopySize::Whole).await;

    assert_eq!(branch.archived_revision(2, 51).await, 51);
}
