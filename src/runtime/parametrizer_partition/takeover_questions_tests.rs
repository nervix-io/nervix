//! What becomes of a record of a key whose branch a parametrizer partition gave to another one.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the one case in which a former partition drops its copy of a moved branch
//!   before the new partition asks it to: a record of the key that it still gets needs a branch
//!   there. That the record waits for no replica of the new partition, begins a branch of its own
//!   and does not lose that to a later forget. That a record in a third partition begins one of its
//!   own as well and leaves the copy alone. That either waits while the new partition has yet to
//!   take the branch over, or rests for a planned move.
//! - **Depends on.** The production schedule application, the partition owner services of one node
//!   and the confirmations that node takes from replicas.
//! - **Must not know.** How the reader of an external partition holds a record back, or when it asks
//!   for the record's branch again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::KeyTakeover;
use nervix_models::DomainStatus;
use nervix_primitives::time::timeout;

use super::super::{
    replica_confirmation_tests::REPLICA,
    tests::at,
    transition_tests::{HANG_GUARD, KeyToMove, inherited_tenant, local},
    *,
};
use crate::runtime::test_fixtures::{RestingOwner, domain, install_test_domain_status, named};

/// A partition of the grown topic beside the two that a key moves between.
const THIRD_PARTITION: Unit = Unit::partition(6);

impl KeyToMove {
    /// The key as a record names it that the producer handed to [`THIRD_PARTITION`]'s external
    /// partition.
    fn named_by_a_record_elsewhere(&self) -> BranchKey {
        inherited_tenant("acme", 6, &self.epoch)
    }
}

/// The external partition a key left hands out one record after another, so everything behind an
/// older record of the key waits with it. No replica is worth that. The record begins a branch of
/// its own, as it does once the former partition was asked to forget the one that moved. The forget
/// that comes later leaves it alone.
#[nervix_primitives::test]
async fn an_older_record_waits_for_no_replica_and_begins_a_branch_of_its_own() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    let moved = moving.is_asked_for(&node).await;

    let began = timeout(
        HANG_GUARD,
        node.place(&moving.named_by_an_older_record(), at(3)),
    )
    .await
    .assured("a record waits for no replica of a partition")
    .assured("the former partition begins a branch for the record");

    assert_ne!(began, moved, "the branch that moved goes on elsewhere");
    assert_eq!(
        node.lifetime_of(moving.claimant, &moving.key).await,
        moved,
        "the older record changes nothing about the branch that moved"
    );
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "neither branch is left to move"
    );

    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "the confirmed removal lets the transition settle"
    );
    assert_eq!(
        node.lifetime_of(moving.holder, &moving.key).await,
        began,
        "the forget is for the branch that moved"
    );
}

/// A claim can end after the former partition released the key and before the new one has the branch,
/// as when the record it was for is gone. The former partition's copy is the only one then, so an
/// older record waits. It also has the new partition take the branch over: the key's next record,
/// which would do so too, may never come.
///
/// The record that the claim was for showed where the key belongs. So the branch goes on in the new
/// partition, and the older record cannot take it back.
#[nervix_primitives::test]
async fn an_older_record_has_a_branch_taken_over_whose_claim_ended_early() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    let older = moving.named_by_an_older_record();
    let released = node.lifetime_of(moving.holder, &moving.key).await;
    node.ask(moving.release())
        .await
        .assured("the former partition releases the key");

    let waits = node.place(&older, at(2)).await;
    assert!(
        waits.is_err(),
        "the only copy of the branch is gone: {waits:?}"
    );
    moving
        .stays(&node, "no other partition has the branch yet")
        .await;

    node.take_keys_over(moving.claimant).await;
    assert_eq!(
        node.lifetime_of(moving.claimant, &moving.key).await,
        released,
        "the new partition goes on with the branch"
    );
    let began = node
        .place(&older, at(3))
        .await
        .assured("the record waits for nothing more once the branch has moved");
    assert_ne!(began, released, "the branch that moved goes on elsewhere");
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "neither branch is left to move"
    );
    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    assert_eq!(node.pending(&moving.epoch), 0);
    assert_eq!(moving.is_asked_for(&node).await, released);
}

/// A partition that rests for a planned move answers nobody, because its next owner would not know
/// what it said. An older record waits for the end of that move like every other question to the
/// partition, and the copy of the branch stays meanwhile.
#[nervix_primitives::test]
async fn an_older_record_waits_while_the_partition_that_has_its_key_moves() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    moving.is_asked_for(&node).await;
    let older = moving.named_by_an_older_record();
    let planned = RestingOwner::of_partition(
        &node.runtime,
        &domain("default"),
        &named("by_tenant"),
        moving.claimant,
    )
    .await;

    let refusal = node
        .place(&older, at(3))
        .await
        .expect_err("nobody says that the new partition has the branch");
    let BranchOwnershipError::Refused(RemoteOperationFailure::NotReady {
        subject: RemoteOperationSubject::MovingUnit { unit, claimant, .. },
    }) = refusal.current_context()
    else {
        panic!("the record does not learn of the move it waits for: {refusal:#}");
    };
    assert_eq!(unit.unit, moving.claimant, "the unit that moves");
    assert_eq!(
        claimant.as_ref(),
        Some(&local()),
        "the node to ask again, once it knows the unit's next owner"
    );
    moving
        .stays(&node, "nobody says that the new partition has the branch")
        .await;

    planned.give_up();
    node.place(&older, at(4))
        .await
        .assured("the partition answers again after the move was given up");
}

/// A producer can hand records of one key to several external partitions. The branch goes on where
/// the first of them came once the topic had grown. The former partition still has a copy of it
/// while a replica of that one lacks the branch. A record in a third partition begins a branch of
/// its own meanwhile, as it does once the copy is gone, and the copy stays for the one it was given
/// to.
#[nervix_primitives::test]
async fn a_record_in_a_third_partition_begins_a_branch_of_its_own() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    // Each partition numbers its lifetimes by itself, so two of them can use the same number.
    node.owner(THIRD_PARTITION, |owner| owner.registry.set_version(100))
        .await;
    let moved = moving.is_asked_for(&node).await;

    let elsewhere = moving.named_by_a_record_elsewhere();
    let began = timeout(HANG_GUARD, node.place(&elsewhere, at(3)))
        .await
        .assured("a record waits for no replica of a partition")
        .assured("the third partition begins a branch for the record");

    assert_ne!(began, moved, "the branch that moved goes on elsewhere");
    assert_eq!(node.lifetime_of(moving.claimant, &moving.key).await, moved);
    moving
        .stays(
            &node,
            "no replica of the partition that has the branch has it",
        )
        .await;

    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    moving.has_moved(&node).await;
    assert_eq!(node.lifetime_of(THIRD_PARTITION, &elsewhere).await, began);
}

/// A claim can end after the former partition released the branch and before the new one has it. A
/// record in a third partition does not get it then. The branch was given for a record that came
/// first, so it goes on where that one belongs. The later record waits until the branch is there,
/// and has it taken over.
#[nervix_primitives::test]
async fn a_record_in_a_third_partition_has_a_branch_taken_over_whose_claim_ended_early() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    node.owner(THIRD_PARTITION, |owner| owner.registry.set_version(100))
        .await;
    let released = node.lifetime_of(moving.holder, &moving.key).await;
    node.ask(moving.release())
        .await
        .assured("the former partition releases the key");
    let mut takeovers = node.service(moving.claimant).takeovers.subscribe();

    let elsewhere = moving.named_by_a_record_elsewhere();
    let waits = node.place(&elsewhere, at(2)).await;
    assert!(
        waits.is_err(),
        "no partition goes on with the branch yet: {waits:?}"
    );
    assert!(!node.holds(THIRD_PARTITION, &elsewhere).await);
    timeout(HANG_GUARD, takeovers.changed())
        .await
        .assured("the record has the partition that was given the branch look for it")
        .assured("this test keeps that partition's service");

    node.take_keys_over(moving.claimant).await;
    assert_eq!(
        node.lifetime_of(moving.claimant, &moving.key).await,
        released
    );
    let began = node
        .place(&elsewhere, at(3))
        .await
        .assured("the record waits for nothing more once the branch goes on");
    assert_ne!(began, released, "the branch that moved goes on elsewhere");
}

/// Asking whether a claimant has a given-away key while `service.claims` is busy (for example
/// during an earlier maintenance or claim pass) must still record demand and wake a follow-up
/// inherited-catalog reconciliation pass once the busy pass finishes.
#[nervix_primitives::test]
async fn a_takeover_question_while_claims_are_busy_still_schedules_another_catalog_pass() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    // Finish the claimant's initial catalog pass before the holder releases the key.
    node.take_keys_over(moving.claimant).await;
    let released = node.lifetime_of(moving.holder, &moving.key).await;
    node.ask(moving.release())
        .await
        .assured("the former partition releases the key");

    let service = node.service(moving.claimant);
    let mut takeovers = service.takeovers.subscribe();
    let busy = service.claims.lock().await;

    let subject = PartitionClaimSubject {
        domain: domain("default"),
        entity: NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
        epoch: moving.epoch.number,
        holder: moving.holder,
        claimant: moving.claimant,
    };
    let answer = node
        .runtime
        .answer_key_takeover(&subject, &moving.key)
        .await
        .assured("a takeover question succeeds while claims are busy");
    assert_eq!(
        answer,
        PartitionTransitionAnswer::Takeover(KeyTakeover::Pending)
    );
    timeout(HANG_GUARD, takeovers.changed())
        .await
        .assured("the takeover question wakes maintenance even while claims are held")
        .assured("this test keeps the service");

    drop(busy);
    node.take_keys_over(moving.claimant).await;
    assert_eq!(
        node.lifetime_of(moving.claimant, &moving.key).await,
        released,
        "the follow-up catalog pass takes the released branch over"
    );
}

/// Asking whether a claimant has a given-away key while the domain is held for a backup capture
/// records catalog demand even though maintenance cannot take keys over until capture ends.
#[nervix_primitives::test]
async fn a_takeover_question_during_a_capture_hold_still_reconciles_once_capture_ends() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    node.take_keys_over(moving.claimant).await;
    let released = node.lifetime_of(moving.holder, &moving.key).await;
    node.ask(moving.release())
        .await
        .assured("the former partition releases the key");

    let default_domain = domain("default");
    install_test_domain_status(&node.runtime, &default_domain, DomainStatus::Paused);
    node.runtime
        .hold_domain_for_capture(&default_domain)
        .assured("the domain exists");
    let subject = PartitionClaimSubject {
        domain: default_domain.clone(),
        entity: NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
        epoch: moving.epoch.number,
        holder: moving.holder,
        claimant: moving.claimant,
    };
    let answer = node
        .runtime
        .answer_key_takeover(&subject, &moving.key)
        .await
        .assured("a takeover question during capture returns Pending");
    assert_eq!(
        answer,
        PartitionTransitionAnswer::Takeover(KeyTakeover::Pending)
    );

    install_test_domain_status(&node.runtime, &default_domain, DomainStatus::Running);
    node.take_keys_over(moving.claimant).await;
    assert_eq!(
        node.lifetime_of(moving.claimant, &moving.key).await,
        released,
        "once capture ends, the recorded catalog pass takes the released branch over"
    );
}

/// `confirm_given_branches` on a local replacement owner (`decides_here == true`) detects the
/// orphaned `Released` branch in the former partition, reads its catalog, wakes the local
/// claimant's maintenance via `answer_key_takeover`, and waits event-driven until the branch
/// appears in the claimant's published view.
#[nervix_primitives::test]
async fn confirm_given_branches_recovers_a_lost_branch_on_a_local_replacement_owner() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    // Mark the claimant's initial catalog pass done before releasing, mirroring a replacement
    // owner whose maintenance only runs again once woken.
    node.take_keys_over(moving.claimant).await;
    let released = node.lifetime_of(moving.holder, &moving.key).await;
    node.ask(moving.release())
        .await
        .assured("the former partition releases the key");

    let default_domain = domain("default");
    let claimant = node.service(moving.claimant);
    let transition = claimant
        .view
        .load()
        .change()
        .assured("the claimant takes part in the transition")
        .as_ref()
        .clone();
    assert!(
        claimant.view.load().entry(&moving.key).is_none(),
        "the replacement owner starts without the released branch"
    );

    let mut takeovers = claimant.takeovers.subscribe();
    let maintenance = async {
        takeovers
            .changed()
            .await
            .assured("confirm_given_branches wakes the local claimant's maintenance");
        node.take_keys_over(moving.claimant).await;
    };
    let (confirmed, ()) = timeout(
        HANG_GUARD,
        futures_util::future::join(
            node.runtime
                .confirm_given_branches(&default_domain, &transition),
            maintenance,
        ),
    )
    .await
    .assured("confirm_given_branches completes once local maintenance recovers the branch");
    assert_eq!(confirmed, ChangeConfirmation::Confirmed);
    assert_eq!(
        claimant
            .view
            .load()
            .entry(&moving.key)
            .map(|entry| entry.incarnation),
        Some(released),
        "the local replacement owner's view now lists the recovered branch"
    );
}
