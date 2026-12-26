//! What becomes of a key that a processor unit took over by its holder's offer, while the unit's
//! state has replicas.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what the holder of such a key is told when it offers the key again, before
//!   and after the unit's replicas have the key, and of the forgets the unit asks for by itself.
//! - **Depends on.** The offers of the key offer tests, and the driven moves, the asked holder and
//!   the replicas of the replica confirmation tests.
//! - **Must not know.** When a holder offers a key, how an offer travels between nodes, or how a
//!   replica takes a copy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::PartitionKeyOfferEnd;

use super::{
    super::key_offers::{NOTHING, end_of},
    *,
};
use crate::runtime::test_fixtures::inherited_tenant_key;

impl DrivenClaims<'_> {
    /// Takes each of `keys` over by the offer of a holder that does not run yet, so the test
    /// reports what the claim brought: the key's window, which the unit's node has stored by then.
    async fn take_over_offered(&mut self, keys: &[&BranchKey]) {
        for key in keys {
            self.unit.store_claimed_window(key).await;
            let offer = self.offer(key);
            self.install_offered().await;
            assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
        }
    }

    /// Offers `key` once more, as its holder does in its next round, and stores the list the unit
    /// saves for the first offer of that round. Returns what the holder is told.
    async fn begin_next_round(&mut self, key: &BranchKey) -> PartitionKeyOfferEnd {
        let again = self.offer(key);
        self.store_owed();
        self.saved().await;
        end_of(again).await
    }

    /// The report of the lookup that the offer of a key asked for, as if it had found `copies`. No
    /// other unit runs on the test's node, so the lookup itself fails.
    async fn looked_up_as(&mut self, copies: LocatedKey) -> ClaimProgress {
        let report = timeout(WAIT, self.reports.recv())
            .await
            .expect("the lookup of an offered key is made once");
        let Some(ProcessorNodeCommand::PartitionClaim(ClaimProgress::Located {
            key, offer, ..
        })) = report
        else {
            panic!("the unit looks an offered key up before it claims it");
        };
        ClaimProgress::Located {
            key,
            result: Ok(Some(copies)),
            offer,
        }
    }
}

/// The units of one node offer their keys one after another, so each answer is given at once, even
/// while the claimant's replica lacks the key. The claimant waits for the replica itself. Then it
/// has the holder forget every key it took over so, all in one request, because the holder stores
/// its list once for each.
#[nervix_primitives::test]
async fn offered_keys_are_forgotten_together_once_the_replica_has_them() {
    let [beta, zeta] = ["beta", "zeta"].map(tenant);
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let _partition = unit.use_keys(&[&beta, &zeta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    claims.take_over_offered(&[&beta, &zeta]).await;
    let mut holder = AskedHolder::beside(&unit);

    assert_eq!(
        claims.begin_next_round(&beta).await,
        PartitionKeyOfferEnd::Keep,
        "no node but the claimant's has the key yet"
    );
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            claimed: 2,
            ..NOTHING
        })
    );
    assert!(
        claims.admit(&beta, 40).is_some(),
        "a moved key's record waits for no replica"
    );
    holder
        .still_holds("no node but the claimant's has the keys yet")
        .await;

    unit.replica_stored_list("node-2");
    assert_eq!(
        end_of(claims.offer(&zeta)).await,
        PartitionKeyOfferEnd::Keep,
        "the replica knows of the key and has nothing of its state"
    );
    holder
        .still_holds("the replica has nothing of either key's state")
        .await;

    let mut keys = [&beta, &zeta];
    keys.sort_by_key(|key| key.fingerprint());
    for key in keys {
        unit.replica_stored_claimed_window("node-2", key);
    }
    let mut stores = Vec::new();
    for key in keys {
        // The holder has not stored that it forgot the first key when it is asked for the second.
        stores.push(holder.is_asked_to_forget(key).await.accept());
    }
    for stored in &mut stores {
        stored.observe(1);
    }
    holder
        .still_holds("each key is forgotten once, and its forget is confirmed")
        .await;
}

/// The unit has nobody to wait for when it has no replicas. It leaves each forget to the holder's
/// next offer then, so no holder is asked for a key twice.
#[nervix_primitives::test]
async fn a_unit_without_replicas_lets_the_next_offer_of_a_key_end_in_its_forget() {
    let [beta, zeta] = ["beta", "zeta"].map(tenant);
    let mut unit = RepartitionedUnit::replicated(&[]).await;
    let _partition = unit.use_keys(&[&beta, &zeta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    claims.take_over_offered(&[&beta, &zeta]).await;
    let mut holder = AskedHolder::beside(&unit);

    assert_eq!(
        claims.begin_next_round(&beta).await,
        PartitionKeyOfferEnd::Forget
    );
    assert_eq!(
        end_of(claims.offer(&zeta)).await,
        PartitionKeyOfferEnd::Forget
    );
    holder
        .still_holds("the answers to its offers let the holder forget the keys")
        .await;
}

/// A holder can get a key back that it forgot, as when its server is lost and a replica goes on
/// from an older list. It offers the key again then. It is told to forget it as long as every
/// replica the claimant has now has the key, however many records have changed the claimant's list
/// since.
#[nervix_primitives::test]
async fn a_key_its_holder_got_back_is_forgotten_only_while_every_replica_has_it() {
    let beta = tenant("beta");
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let _partition = unit.use_keys(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    claims.take_over_offered(&[&beta]).await;
    let mut holder = AskedHolder::beside(&unit);
    assert_eq!(
        claims.begin_next_round(&beta).await,
        PartitionKeyOfferEnd::Keep
    );
    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &beta);
    holder.forgets(&beta).await;

    let recorded = claims
        .instances
        .touch(&Some(beta.clone()), Timestamp::from_unix_nanos(2_000));
    assert!(recorded.is_some(), "the key's branch runs in the claimant");
    assert_eq!(
        end_of(claims.offer(&beta)).await,
        PartitionKeyOfferEnd::Forget
    );

    unit.assign(LOCAL, &["node-3"], HISTORY);
    assert_eq!(
        end_of(claims.offer(&beta)).await,
        PartitionKeyOfferEnd::Keep,
        "the replica the schedule names now has nothing of the key"
    );
    unit.replica_stored_list("node-3");
    unit.replica_stored_claimed_window("node-3", &beta);
    assert_eq!(
        end_of(claims.offer(&beta)).await,
        PartitionKeyOfferEnd::Forget
    );
    holder
        .still_holds("the answer to its offer lets the holder forget the key")
        .await;
}

/// After its topic grew, a unit that started again finds out by a lookup which copy of a key is the
/// newest, also when the key's holder offers its own. The unit's own copy can be the newest one. The
/// key stays here then, and the holder's older copy goes once the replica has the key.
#[nervix_primitives::test]
async fn an_offered_copy_older_than_the_units_own_stays_until_the_replica_has_the_key() {
    let beta = inherited_tenant_key("beta", 5, PartitionEpochNumber::FIRST);
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.decide_inherited_partitions();
    unit.store_claimed_window(&beta).await;
    let restored = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, restored);
    let offer = claims.offer(&beta);
    let found = claims
        .looked_up_as(LocatedKey {
            holder: CLAIMANT,
            outdated: vec![HOLDER],
        })
        .await;
    let mut holder = AskedHolder::beside(&unit);
    let resumed = claims.progress(found);
    assert!(
        resumed.install.is_none(),
        "the key goes on from the unit's own copy"
    );
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    claims.store_owed();
    claims.saved().await;
    holder
        .still_holds("the replica has not confirmed the key yet")
        .await;

    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &beta);
    holder.forgets(&beta).await;
}
