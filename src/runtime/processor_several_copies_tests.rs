//! Which copy of a key a processor unit goes on from when several units have one, and when the other
//! units forget theirs.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a key whose external partition changed more than once: the copy its unit
//!   claims, the one it falls back to when that copy is gone, what becomes of an older copy of its
//!   own, and in which order the units with the other copies are asked to forget them.
//! - **Depends on.** The driven moves, the asked and the running holder, and the replicas of the
//!   replica confirmation tests.
//! - **Must not know.** How a lookup tells the age of a copy, or how a holder forgets a key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::runtime::test_fixtures::inherited_tenant_key;

/// The unit the tests' key was in before it moved on to `HOLDER`.
const EARLIER_HOLDER: Unit = Unit::partition(2);

/// The key `beta`, which its topic's fifth partition places in the claimant.
fn beta() -> BranchKey {
    inherited_tenant_key("beta", 5, PartitionEpochNumber::FIRST)
}

/// The newest copy of a key in `HOLDER`, and the one that `EARLIER_HOLDER` kept.
fn in_both_holders() -> LocatedKey {
    LocatedKey {
        holder: HOLDER,
        outdated: vec![EARLIER_HOLDER],
    }
}

/// The report that a lookup found the `copies` of `key`.
fn located(key: &BranchKey, copies: LocatedKey) -> ClaimProgress {
    ClaimProgress::Located {
        key: key.clone(),
        result: Ok(Some(copies)),
        offer: None,
    }
}

/// The report that the unit with the newest of the `copies` of `key` has it no more.
fn newest_is_gone(key: &BranchKey, copies: LocatedKey) -> ClaimProgress {
    ClaimProgress::Claimed {
        key: key.clone(),
        copies,
        result: Ok(ClaimedKey::Absent),
        offer: None,
    }
}

impl<'unit> DrivenClaims<'unit> {
    /// The moves of `unit`, whose restore brought back the branches in `instances`, once a row of
    /// `key` arrived and a lookup found the key's `copies`.
    fn of_located(
        unit: &'unit RepartitionedUnit,
        instances: ProcessorParts,
        key: &BranchKey,
        copies: LocatedKey,
    ) -> Self {
        let mut claims = Self::begin(unit, instances);
        assert!(
            !claims.runs(key),
            "the row waits until the unit knows where its key lies"
        );
        let found = claims.progress(located(key, copies));
        assert!(
            found.install.is_none() && found.refused.is_none() && !claims.runs(key),
            "the row waits for the newest copy"
        );
        claims
    }
}

/// The newest copy of a key may have reached none of its holder's replicas yet, so the loss of one
/// server can take it along, and an older one is the best that is left then. So every copy stays
/// until the claimant's replica has the key. The oldest goes first after that: whoever looks for the
/// key in between never finds an outdated copy alone.
#[nervix_primitives::test]
async fn every_copy_of_a_claimed_key_stays_until_the_replica_has_it_and_the_oldest_goes_first() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.decide_inherited_partitions();
    let mut newest = AskedHolder::beside(&unit);
    let mut older = AskedHolder::at(&unit, EARLIER_HOLDER);
    let beta = beta();
    let mut claims = DrivenClaims::of_located(&unit, unit.parts(), &beta, in_both_holders());
    unit.store_claimed_window(&beta).await;
    claims.install_from(&beta, 4, in_both_holders()).await;
    claims.record(&[&beta]).await;
    for holder in [&mut newest, &mut older] {
        holder
            .still_holds("no node but the claimant's has the key yet")
            .await;
    }

    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &beta);
    let forgetting = older.is_asked_to_forget(&beta).await;
    newest
        .still_holds("the outdated copy would be the only one a lookup finds")
        .await;
    forgetting.confirm();
    newest.forgets(&beta).await;
}

/// A copy that stays for good keeps every newer one, so a lookup goes on telling which is outdated.
#[nervix_primitives::test]
async fn a_copy_that_cannot_be_forgotten_keeps_the_newer_one_beside_it() {
    let mut unit = RepartitionedUnit::replicated(&[]).await;
    unit.decide_inherited_partitions();
    let mut newest = AskedHolder::beside(&unit);
    let mut older = AskedHolder::at(&unit, EARLIER_HOLDER);
    let beta = beta();
    let mut claims = DrivenClaims::of_located(&unit, unit.parts(), &beta, in_both_holders());
    claims.install_from(&beta, 4, in_both_holders()).await;
    claims.record(&[&beta]).await;

    older
        .is_asked_to_forget(&beta)
        .await
        .refuse(RemoteOperationFailure::failed(
            unit.refused_operation(),
            "the holder cannot store that the key is gone".to_string(),
        ));
    assert!(matches!(
        claims.next_settlement().await,
        ClaimProgress::Forgotten {
            page,
            result: Err(_)
        } if page == ForgetPage::of(&beta, EARLIER_HOLDER)
    ));
    newest
        .still_holds("the outdated copy would be the only one a lookup finds")
        .await;
}

/// The unit a key belongs in can have its newest copy itself. The key's rows go on here at once, and
/// the older copies elsewhere stay until the replica has the key.
#[nervix_primitives::test]
async fn the_older_copies_of_a_key_that_goes_on_here_stay_until_the_replica_has_it() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.decide_inherited_partitions();
    let mut older = AskedHolder::beside(&unit);
    let beta = beta();
    unit.store_claimed_window(&beta).await;
    let restored = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, restored);
    assert!(!claims.runs(&beta));
    let found = claims.progress(located(
        &beta,
        LocatedKey {
            holder: CLAIMANT,
            outdated: vec![HOLDER],
        },
    ));
    assert!(
        found.install.is_none() && found.refused.is_none() && claims.runs(&beta),
        "the key's row waits for no replica"
    );
    claims.store_owed();
    claims.saved().await;
    older
        .still_holds("the replica has not confirmed the key yet")
        .await;

    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &beta);
    older.forgets(&beta).await;
}

/// The newest copy can be gone with its server, before that server's replicas had it. The key then
/// goes on from the next newest one, and it begins anew only once no unit has one.
#[nervix_primitives::test]
async fn a_key_whose_newest_copy_is_gone_goes_on_from_the_next_newest() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    unit.decide_inherited_partitions();
    let mut older = AskedHolder::at(&unit, EARLIER_HOLDER);
    let beta = beta();
    let mut claims = DrivenClaims::of_located(&unit, unit.parts(), &beta, in_both_holders());

    let next = claims.progress(newest_is_gone(&beta, in_both_holders()));
    assert!(
        next.install.is_none() && next.refused.is_none() && !claims.runs(&beta),
        "the row waits for the older copy"
    );
    let (asked, step) = timeout(WAIT, older.next_step())
        .await
        .expect("the unit with the older copy is asked for it");
    assert_eq!(asked, beta);
    assert!(matches!(step, HolderStep::Release { .. }));

    let begun = claims.progress(newest_is_gone(&beta, LocatedKey::only_in(EARLIER_HOLDER)));
    assert!(
        begun.install.is_none() && begun.refused.is_none() && claims.runs(&beta),
        "the key begins anew once no unit has a copy"
    );
}

/// The claimant may have an older copy of the key itself. It keeps that one until it has the newer
/// one, so the key goes on from there when the newest is gone.
#[nervix_primitives::test]
async fn a_key_whose_newest_copy_is_gone_goes_on_from_the_units_own_older_one() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    unit.decide_inherited_partitions();
    let beta = beta();
    let copies = LocatedKey {
        holder: HOLDER,
        outdated: vec![CLAIMANT],
    };
    let restored = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::of_located(&unit, restored, &beta, copies.clone());
    assert!(
        claims.parts.contains_key(&Some(beta.clone())),
        "the unit keeps its copy while it has no newer one"
    );

    let resumed = claims.progress(newest_is_gone(&beta, copies));
    assert!(resumed.install.is_none() && resumed.refused.is_none() && claims.runs(&beta));
    assert_eq!(claims.parts.incarnation_of(&Some(beta)), Some(4));
}

/// A key can come back to a unit that still has the copy from before the key left it. After a
/// restart the unit even runs that copy as the key's branch. The key goes on from its newest copy
/// all the same, and nothing of the older one gets into its results.
#[nervix_primitives::test]
async fn a_key_that_comes_back_to_a_unit_goes_on_from_its_newest_copy() {
    let mut unit = RepartitionedUnit::replicated(&[]).await;
    unit.decide_inherited_partitions();
    let beta = beta();
    let outdated = OpenBranch {
        key: Some(beta.clone()),
        incarnation: 4,
        latency: 5,
    };
    unit.fixture
        .store_checkpoints(&unit.runtime, &unit.domain, 5, &[outdated])
        .await;
    let input = unit.feed();
    let claimant = unit.start(&input).await;
    unit.run_beside(CLAIMANT, claimant.commands.clone());
    let holder = RunningHolder::beside(&unit, &beta, HISTORY).await;

    let row = unit.send(&input, &beta, 20).await;
    // A checkpoint takes every queued input before it answers.
    claimant
        .checkpoint()
        .await
        .expect("the claimant checkpoints its branches");
    let copies = LocatedKey {
        holder: HOLDER,
        outdated: vec![CLAIMANT],
    };
    report(&claimant, located(&beta, copies)).await;
    assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
    unit.until_window_holds(&beta, &[10, 20]).await;
    // The holder forgets the key once the claimant's node has it.
    holder.processor.until_it_runs(&[]).await;
    claimant.stop().await;
    holder.processor.stop().await;

    assert_eq!(unit.stored_window(&beta).await, Some(vec![10, 20]));
}

/// The outdated copy can still run here as the key's branch. That branch ends only once the newer
/// copy is here, and it saves its end, which a replica can take over too. The newer copy is filed
/// after that save as well, so a replica that reports the save hasn't confirmed the copy.
#[nervix_primitives::test]
async fn a_replica_with_the_end_of_an_outdated_branch_has_not_confirmed_the_newer_copy() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.decide_inherited_partitions();
    let beta = beta();
    let outdated = || OpenBranch {
        key: Some(beta.clone()),
        incarnation: 4,
        latency: 5,
    };
    unit.fixture
        .store_checkpoints(&unit.runtime, &unit.domain, 5, &[outdated()])
        .await;
    unit.fixture
        .store_window(&unit.runtime, &unit.domain, 50, &outdated())
        .await;
    let input = unit.feed();
    let claimant = unit.start(&input).await;
    unit.run_beside(CLAIMANT, claimant.commands.clone());
    let holder = RunningHolder::beside(&unit, &beta, HISTORY).await;
    let row = unit.send(&input, &beta, 20).await;
    // A checkpoint takes every queued input before it answers.
    claimant
        .checkpoint()
        .await
        .expect("the claimant checkpoints its branches");
    let copies = LocatedKey {
        holder: HOLDER,
        outdated: vec![CLAIMANT],
    };
    report(&claimant, located(&beta, copies)).await;
    assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
    unit.until_window_holds(&beta, &[10, 20]).await;

    unit.replica_stored_list("node-2");
    // The outdated branch went on from number 50, and its end is number 51.
    unit.replica_stored("node-2", unit.window_of(&beta), 51);
    holder
        .still_has(&beta, "the replica has the outdated branch's end alone")
        .await;
    unit.replica_stored("node-2", unit.window_of(&beta), 52);
    holder.processor.until_it_runs(&[]).await;
    claimant.stop().await;
    holder.processor.stop().await;

    assert_eq!(unit.stored_window(&beta).await, Some(vec![10, 20]));
}
