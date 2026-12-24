//! How a processor unit takes over a key whose holder waits for it to do so.
//!
//! After a topic grew, a record can arrive in the partition its key left, while the unit there still
//! has the branch that another partition took over. That unit lets the record wait, and demands that
//! the branch's new unit takes the branch over now.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what a demand does at the unit it reaches: when the key is not there yet,
//!   when the unit restored it, claims it already for a record or an offer, or has settled it.
//! - **Depends on.** The driven claims and the repartitioned unit of the claim settlement tests, and
//!   the offers of the key offer tests.
//! - **Must not know.** When a holder demands a key, or how a demand travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::runtime::{
    partition_key_handover::DemandedKey, processor_partition_moves::TakenOffer,
    test_fixtures::inherited_tenant_key,
};

/// A key that settled here.
const SETTLED: UnitPartitionCounts = UnitPartitionCounts {
    claimed: 1,
    ..NOTHING
};

/// The claimant of a parametrizer that follows a topic which grew from four partitions to eight.
/// Its partition took over `beta`, whose branch goes on as the lifetime [`INCARNATION`].
struct NewUnit {
    unit: RepartitionedUnit,
    partition: TestBranchPartition,
    beta: BranchKey,
}

impl NewUnit {
    fn new() -> Self {
        let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
        unit.inherit_partitions();
        let beta = inherited_tenant_key("beta", 5, unit.transition.epoch);
        let partition = unit.follow_partition();
        partition.replace(1, [(beta.clone(), INCARNATION)]);
        Self {
            unit,
            partition,
            beta,
        }
    }

    fn claims(&self) -> DrivenClaims<'_> {
        DrivenClaims::begin(&self.unit, ProcessorBranches::new())
    }
}

impl DrivenClaims<'_> {
    /// Has the holder demand that this unit takes `key` over, as the unit's loop hands a demand on.
    fn demand(&mut self, key: &BranchKey) {
        self.demand_in(self.unit.transition.epoch, key);
    }

    fn demand_in(&mut self, epoch: PartitionEpochNumber, key: &BranchKey) {
        let demanded = DemandedKey {
            epoch,
            key: key.clone(),
            holder: HOLDER,
        };
        self.moves
            .take_demand(&self.context, &self.template, &self.instances, demanded);
    }

    /// Tells the unit that the lookup of `key` found it in `holder`.
    fn find(&mut self, key: &BranchKey, holder: Unit, offer: Option<TakenOffer>) {
        let outcome = self.progress(ClaimProgress::Located {
            key: key.clone(),
            result: Ok(Some(holder)),
            offer,
        });
        assert!(outcome.released.is_empty() && outcome.install.is_none());
    }

    /// Waits until the lookup of an offered key reported, which failed since no holder runs on the
    /// test's node, and tells the unit that it found the key in its holder.
    async fn find_offered(&mut self) {
        let report = timeout(WAIT, self.reports.recv())
            .await
            .expect("a lookup without a holder fails");
        let Some(ProcessorNodeCommand::PartitionClaim(ClaimProgress::Located {
            key,
            result: Err(_),
            offer,
        })) = report
        else {
            panic!("the unit looks an offered key up before it claims it");
        };
        self.find(&key, HOLDER, offer);
    }
}

/// The unit has nothing of the key. It claims the branch as it does for a record, and has the
/// holder forget the key once a stored lifecycle names it.
#[nervix_primitives::test]
async fn a_demanded_key_is_claimed_and_stored_without_a_record_of_it() {
    let new = NewUnit::new();
    let mut claims = new.claims();
    claims.demand(&new.beta);
    assert_eq!(
        new.unit.counts(),
        Some(UnitPartitionCounts {
            waiting: 1,
            ..NOTHING
        }),
        "the unit looks the key up first"
    );
    claims.find(&new.beta, HOLDER, None);
    assert_eq!(new.unit.counts(), Some(ONE_CLAIM));

    claims.install(&new.beta, INCARNATION).await;
    claims.assert_unsettled().await;
    claims.store_owed();
    claims.saved().await;
    assert_eq!(new.unit.stored(), named_branches(&[&new.beta]));
    assert_eq!(claims.settle(&new.beta).await, Vec::<i64>::new());
    claims.asked_to_forget(&new.beta).await;
    assert_eq!(new.unit.counts(), Some(SETTLED));
    assert!(
        claims.admit(&new.beta, 20).is_some(),
        "the key's next record runs at once"
    );
}

/// The holder's offer brought the branch, and nothing waited for it since, so the unit had no reason
/// to store its lifecycle early. The demand gives it one.
#[nervix_primitives::test]
async fn a_key_that_an_offer_brought_is_stored_on_demand() {
    let new = NewUnit::new();
    let mut claims = new.claims();
    let offer = claims.offer(&new.beta);
    claims.find_offered().await;
    claims.install_offered().await;
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    claims.store_owed();
    assert!(!claims.save.runs(), "an offered key asks for no save");

    claims.demand(&new.beta);
    claims.assert_unsettled().await;
    claims.store_owed();
    claims.saved().await;
    assert_eq!(claims.settle(&new.beta).await, Vec::<i64>::new());
    claims.asked_to_forget(&new.beta).await;
    assert_eq!(new.unit.counts(), Some(SETTLED));
}

/// An offered claim is given up as soon as a step of it fails. One that a holder waits for goes on.
#[nervix_primitives::test]
async fn a_demand_keeps_an_offered_claim_going_whose_step_failed() {
    let new = NewUnit::new();
    let mut claims = new.claims();
    let offer = claims.offer(&new.beta);
    claims.demand(&new.beta);
    let failed = timeout(WAIT, claims.reports.recv())
        .await
        .expect("a lookup without a holder fails");
    let Some(ProcessorNodeCommand::PartitionClaim(failed)) = failed else {
        panic!("the unit's claim tasks report their progress");
    };
    assert!(matches!(
        failed,
        ClaimProgress::Located { result: Err(_), .. }
    ));
    assert!(claims.progress(failed).install.is_none());
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    assert_eq!(new.unit.counts(), Some(ONE_CLAIM));

    claims.find(&new.beta, HOLDER, None);
    claims.install(&new.beta, INCARNATION).await;
    claims.store_owed();
    claims.saved().await;
    assert_eq!(claims.settle(&new.beta).await, Vec::<i64>::new());
    claims.asked_to_forget(&new.beta).await;
}

/// The key settled here, but its holder never heard of that, or restored an earlier copy since. The
/// stored lifecycle names the key already, so the holder is asked again at once.
#[nervix_primitives::test]
async fn the_holder_of_a_settled_key_is_asked_again_to_forget_it() {
    let new = NewUnit::new();
    let mut claims = new.claims();
    claims.demand(&new.beta);
    claims.find(&new.beta, HOLDER, None);
    claims.install(&new.beta, INCARNATION).await;
    claims.store_owed();
    claims.saved().await;
    assert_eq!(claims.settle(&new.beta).await, Vec::<i64>::new());
    claims.asked_to_forget(&new.beta).await;

    claims.demand(&new.beta);
    claims.store_owed();
    assert!(!claims.save.runs(), "nothing is left to store");
    claims.asked_to_forget(&new.beta).await;
    assert_eq!(new.unit.counts(), Some(SETTLED));

    // The partition began the key anew since, so the holder's copy is another branch's.
    new.partition
        .replace(2, [(new.beta.clone(), INCARNATION + 1)]);
    claims.demand(&new.beta);
    claims.assert_unsettled().await;
}

/// A record waits for the key's claim already. The demand starts nothing further, and the record
/// still runs once.
#[nervix_primitives::test]
async fn a_demand_for_a_key_that_a_record_waits_for_changes_nothing() {
    let new = NewUnit::new();
    let mut claims = new.claims();
    assert!(claims.admit(&new.beta, 20).is_none());
    claims.find(&new.beta, HOLDER, None);
    assert_eq!(new.unit.counts(), Some(ONE_CLAIM));
    claims.demand(&new.beta);
    assert_eq!(new.unit.counts(), Some(ONE_CLAIM));

    claims.install(&new.beta, INCARNATION).await;
    claims.demand(&new.beta);
    claims.store_owed();
    claims.saved().await;
    assert_eq!(claims.settle(&new.beta).await, vec![20]);
    claims.asked_to_forget(&new.beta).await;
    claims.assert_unsettled().await;
}

/// A unit that restarted has the key again, and does not know yet that it is its own. It finds that
/// out on demand. The lookup has every other copy forgotten.
#[nervix_primitives::test]
async fn a_restarted_unit_looks_a_demanded_key_up_and_keeps_it() {
    let new = NewUnit::new();
    let restored = new
        .unit
        .restored_branches(&[(&new.beta, INCARNATION)])
        .await;
    let mut claims = DrivenClaims::begin(&new.unit, restored);
    claims.demand(&new.beta);
    assert_eq!(
        new.unit.counts(),
        Some(UnitPartitionCounts {
            held: 1,
            waiting: 1,
            ..NOTHING
        })
    );
    claims.find(&new.beta, CLAIMANT, None);
    assert_eq!(new.unit.counts(), Some(NOTHING));
    assert!(claims.admit(&new.beta, 20).is_some());
}

/// The holder waited in another epoch, which this unit's part does not belong to.
#[nervix_primitives::test]
async fn a_demand_of_another_epoch_starts_nothing() {
    let new = NewUnit::new();
    let mut claims = new.claims();
    claims.demand_in(new.unit.transition.epoch.next(), &new.beta);
    assert_eq!(new.unit.counts(), Some(NOTHING));
    claims.assert_unsettled().await;
}
