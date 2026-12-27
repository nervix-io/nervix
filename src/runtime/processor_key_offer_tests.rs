//! How a processor unit takes over a key its holder offers, without a record of the key.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of an offered claim from the offer to the answer that lets the holder forget
//!   the key, of a record that arrives at each point of it, of a planned move of the claimant that
//!   meets it, and of everything that ends it early.
//! - **Depends on.** The driven claims and the repartitioned unit of the claim settlement tests.
//! - **Must not know.** When a holder offers a key, or how an offer travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::PartitionKeyOfferEnd;

use super::*;
use crate::runtime::{
    parametrizer_partition::TestBranchPartition, partition_claims::PartitionClaimError,
    processor_partition_moves::OfferedKey, test_fixtures::unpaced_domain_state,
};

/// The lifetime every offered key's branch goes on as.
const INCARNATION: u64 = 4;

type OfferEnd = oneshot::Receiver<PartitionKeyOfferEnd>;

impl RepartitionedUnit {
    /// Has the table of the unit's partition name each of `keys` as the lifetime [`INCARNATION`],
    /// as it does while the keys are in use.
    pub(super) fn use_keys(&mut self, keys: &[&BranchKey]) -> TestBranchPartition {
        let partition = self.follow_partition();
        partition.replace(1, keys.iter().map(|key| ((*key).clone(), INCARNATION)));
        partition
    }
}

/// The claimant, whose partition's table names each of `keys` as the lifetime [`INCARNATION`].
fn unit_using(keys: &[&BranchKey]) -> (RepartitionedUnit, TestBranchPartition) {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let partition = unit.use_keys(keys);
    (unit, partition)
}

/// The holder's offer of `key` in `epoch`, and how it ends.
fn offer_in(epoch: PartitionEpochNumber, key: &BranchKey) -> (OfferedKey, OfferEnd) {
    let (end, ended) = oneshot::channel();
    let offered = OfferedKey {
        epoch,
        key: key.clone(),
        holder: HOLDER,
        end,
    };
    (offered, ended)
}

/// How an offer ended, which it must have by now or do soon.
pub(super) async fn end_of(offer: OfferEnd) -> PartitionKeyOfferEnd {
    timeout(WAIT, offer)
        .await
        .expect("the offer ends")
        .expect("the unit answers the offer it took")
}

impl RepartitionedUnit {
    /// Offers the unit, which `processor` runs, `key` as the key's holder does.
    async fn offer(&self, processor: &RunningProcessor, key: &BranchKey) -> OfferEnd {
        let (offered, ended) = offer_in(self.transition.epoch, key);
        processor
            .commands
            .send(ProcessorNodeCommand::PartitionOffer(offered))
            .await
            .expect("the unit takes the command");
        ended
    }
}

impl DrivenClaims<'_> {
    /// Offers the unit `key`, as the unit's loop hands an offer over.
    pub(super) fn offer(&mut self, key: &BranchKey) -> OfferEnd {
        let (offered, ended) = offer_in(self.unit.transition.epoch, key);
        self.take(offered);
        ended
    }

    fn take(&mut self, offered: OfferedKey) {
        let work = NodeQuiesceWorkGuard::begin(self.counters());
        self.moves.take_offer(
            &self.context,
            &self.template,
            &self.instances,
            offered,
            work,
        );
    }

    fn counters(&self) -> Arc<crate::runtime::NodeQuiesceCounters> {
        self.unit
            .runtime
            .unit_quiesce_counters(&self.unit.domain, self.template.owner.clone())
    }

    /// The report of the next claim, which failed since no holder runs on the test's node.
    async fn failed_claim(&mut self) -> ClaimProgress {
        timeout(WAIT, async {
            loop {
                let Some(ProcessorNodeCommand::PartitionClaim(progress)) =
                    self.reports.recv().await
                else {
                    panic!("the unit's claim tasks report their progress");
                };
                if let ClaimProgress::Claimed { result: Err(_), .. } = progress {
                    return progress;
                }
            }
        })
        .await
        .expect("a claim without a holder fails")
    }

    /// The report of the next claim as a holder that gave the key away would have caused it.
    async fn answered_claim(&mut self) -> ClaimProgress {
        let ClaimProgress::Claimed {
            key, copies, offer, ..
        } = self.failed_claim().await
        else {
            panic!("a claim reports as one");
        };
        ClaimProgress::Claimed {
            key,
            result: Ok(ClaimedKey::Installed {
                origin: ClaimOrigin {
                    holder: HOLDER,
                    start: holder_start(1),
                },
                incarnation: INCARNATION,
                last_activity: Timestamp::from_unix_nanos(1_000),
                claimed_copy: None,
                checkpoint: None,
            }),
            copies,
            offer,
        }
    }

    /// Reports the claim of the offered key as answered, and installs its branch.
    pub(super) async fn install_offered(&mut self) {
        let answered = self.answered_claim().await;
        let outcome = self.progress(answered);
        assert!(outcome.released.is_empty());
        let Some(install) = outcome.install else {
            panic!("an offered claim that brought the key's state asks for its branch");
        };
        assert!(install.is_offered());
        let built = install.begin(&self.context, &self.template).outcome().await;
        let released = self.moves.finish_install(
            &self.context,
            &self.template,
            &mut self.instances,
            install,
            built,
        );
        assert!(released.is_empty());
    }

    /// Hands the unit `report` while a step of the unit holds it back. Returns it when it has to
    /// wait for that step.
    fn give_way(&mut self, report: ClaimProgress) -> Option<ClaimProgress> {
        self.moves
            .give_way(&self.context, &self.template, &self.instances, report)
    }

    /// Takes a report that ends an offered claim, which then leaves nothing behind.
    fn assert_given_up(&mut self, report: ClaimProgress) {
        let outcome = self.progress(report);
        assert!(outcome.install.is_none() && outcome.released.is_empty());
        assert_eq!(self.unit.counts(), Some(NOTHING));
    }
}

pub(super) const NOTHING: UnitPartitionCounts = UnitPartitionCounts {
    held: 0,
    claiming: 0,
    waiting: 0,
    claimed: 0,
};

/// An offered key moves without a record: its branch runs here, its holder keeps its copy until a
/// stored lifecycle names the key, and the unit stores one only once the key is offered again.
#[nervix_primitives::test]
async fn an_offered_key_moves_without_a_record_and_is_forgotten_once_a_stored_lifecycle_names_it() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let mut first = claims.offer(&beta);
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            claiming: 1,
            ..NOTHING
        })
    );
    assert_eq!(
        claims.counters().admitted_work(),
        1,
        "a hold of the unit waits for the claim it took up"
    );
    assert!(first.try_recv().is_err(), "the holder waits for the claim");

    claims.install_offered().await;
    assert_eq!(end_of(first).await, PartitionKeyOfferEnd::Keep);
    assert_eq!(claims.counters().admitted_work(), 0);
    claims.store_owed();
    assert!(
        !claims.save.runs(),
        "an installed key asks for no save of its own"
    );

    let mut again = claims.offer(&beta);
    assert!(
        again.try_recv().is_err(),
        "the holder may not forget the key before a stored lifecycle names it"
    );
    claims.store_owed();
    claims.saved().await;
    assert_eq!(end_of(again).await, PartitionKeyOfferEnd::Forget);
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            claimed: 1,
            ..NOTHING
        })
    );
    assert!(
        claims.admit(&beta, 40).is_some(),
        "the moved key's next record runs at once"
    );
}

/// The first repeated offer stores the lifecycle once for every key the unit took over.
#[nervix_primitives::test]
async fn one_stored_lifecycle_settles_every_key_the_unit_took_over() {
    let [first, second] = [tenant("beta"), tenant("zeta")];
    let (unit, _partition) = unit_using(&[&first, &second]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    for key in [&first, &second] {
        let offer = claims.offer(key);
        claims.install_offered().await;
        assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    }
    let again = claims.offer(&first);
    claims.store_owed();
    claims.saved().await;
    assert_eq!(end_of(again).await, PartitionKeyOfferEnd::Forget);
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            claimed: 2,
            ..NOTHING
        })
    );
    let again = claims.offer(&second);
    claims.store_owed();
    assert!(!claims.save.runs(), "the second key needs no save");
    assert_eq!(end_of(again).await, PartitionKeyOfferEnd::Forget);
}

/// The claimant, which took `key` over by an offer that ended, and the end of the next offer of it.
/// This node's copy for a backup has begun, and the lifecycle that names the key is stored.
async fn offered_again_during_a_copy<'unit>(
    unit: &'unit RepartitionedUnit,
    key: &BranchKey,
) -> (DrivenClaims<'unit>, OfferEnd) {
    let mut claims = DrivenClaims::begin(unit, ProcessorBranches::new());
    let first = claims.offer(key);
    claims.install_offered().await;
    assert_eq!(end_of(first).await, PartitionKeyOfferEnd::Keep);
    let again = claims.offer(key);
    unit.begin_capture();
    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[key]));
    (claims, again)
}

/// While this node copies its state for a backup, the holder of a key it took over keeps the key
/// for its own copy: it may forget the key only once the domain runs again.
#[nervix_primitives::test]
async fn an_offered_key_stays_with_its_holder_during_a_copy_of_the_claimants_node() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let (_claims, mut again) = offered_again_during_a_copy(&unit, &beta).await;
    assert!(
        timeout(Duration::from_millis(100), &mut again)
            .await
            .is_err(),
        "the holder may not forget the key while this node copies its state"
    );
    unit.resume();
    assert_eq!(end_of(again).await, PartitionKeyOfferEnd::Forget);
}

/// A unit that ends during the copy tells the holder nothing, which then keeps the key.
#[nervix_primitives::test]
async fn a_unit_that_ends_during_a_copy_of_its_node_lets_no_holder_forget_an_offered_key() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let (claims, again) = offered_again_during_a_copy(&unit, &beta).await;
    drop(claims);
    assert!(
        timeout(WAIT, again)
            .await
            .expect("the offer ends with the unit")
            .is_err(),
        "nobody told the holder to forget the key"
    );
}

/// A record that arrives while the offered claim is in flight, before or after the claim installed
/// the key's branch, waits like any other for the lifecycle that names the key, and then runs.
#[nervix_primitives::test]
async fn a_record_that_arrives_during_an_offered_claim_runs_once_the_claim_settled() {
    for installed_first in [false, true] {
        let beta = tenant("beta");
        let (unit, _partition) = unit_using(&[&beta]);
        let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
        let offer = claims.offer(&beta);
        if installed_first {
            claims.install_offered().await;
            assert!(claims.admit(&beta, 20).is_none());
        } else {
            assert!(claims.admit(&beta, 20).is_none());
            claims.install_offered().await;
        }
        assert!(claims.admit(&beta, 30).is_none());
        assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
        claims.assert_unsettled().await;
        claims.store_owed();
        claims.saved().await;
        assert_eq!(claims.settle(&beta).await, vec![20, 30]);
        claims.asked_to_forget(&beta).await;
        assert_eq!(
            unit.counts(),
            Some(UnitPartitionCounts {
                claimed: 1,
                ..NOTHING
            })
        );
    }
}

/// An offered claim that fails leaves the key in its holder and nothing behind.
#[nervix_primitives::test]
async fn a_failed_offered_claim_leaves_the_key_in_its_holder() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let offer = claims.offer(&beta);
    let failed = claims.failed_claim().await;
    claims.assert_given_up(failed);
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    assert_eq!(claims.counters().admitted_work(), 0);
}

/// A claim that input waits for would wait here for the revision that names the holder's owner. An
/// offered claim ends instead, so that its holder can offer its other keys meanwhile.
#[nervix_primitives::test]
async fn an_offered_claim_waits_for_nothing_that_could_end_its_failure() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    install_test_domain_revision(
        &unit.runtime,
        &unit.domain,
        test_execution_revision(&unit.domain, Vec::new()),
        DomainRoutingSnapshot::default(),
    );
    let offer = claims.offer(&beta);
    let failed = claims.failed_claim().await;
    let ClaimProgress::Claimed {
        result: Err(error), ..
    } = &failed
    else {
        panic!("a claim without a holder fails");
    };
    assert!(
        matches!(
            error.current_context(),
            PartitionClaimError::UnitUnowned { .. }
        ),
        "found {error:?}"
    );
    claims.assert_given_up(failed);
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    assert_eq!(claims.counters().admitted_work(), 0);
}

/// A record that waits behind an offered claim does not pay for that claim's failure: the unit
/// claims the key for the record at once.
#[nervix_primitives::test]
async fn a_record_behind_a_failed_offered_claim_claims_its_key_at_once() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let offer = claims.offer(&beta);
    let failed = claims.failed_claim().await;
    assert!(claims.admit(&beta, 20).is_none());
    assert!(claims.progress(failed).install.is_none());
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    let retried = claims.failed_claim().await;
    assert!(
        matches!(&retried, ClaimProgress::Claimed { key, offer: None, .. } if *key == beta),
        "the record's own claim goes to the holder"
    );
}

/// The holder's copy of a lifetime the table has ended since is not installed.
#[nervix_primitives::test]
async fn an_offered_copy_of_an_ended_lifetime_is_not_installed() {
    let beta = tenant("beta");
    let (unit, partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let offer = claims.offer(&beta);
    partition.replace(2, [(beta.clone(), INCARNATION + 1)]);
    let answered = claims.answered_claim().await;
    claims.assert_given_up(answered);
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
}

/// A WASM state reset gives up the offered claims it finds in flight, and only those: a key that is
/// offered once the unit let go of the reset is claimed again.
#[nervix_primitives::test]
async fn a_reset_gives_up_the_offered_claims_in_flight() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let offer = claims.offer(&beta);
    claims
        .moves
        .follow_reset(Some(WasmStateResetScope::AllBranches));
    let answered = claims.answered_claim().await;
    claims.assert_given_up(answered);
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    claims.moves.follow_reset(None);

    let after = claims.offer(&beta);
    claims.install_offered().await;
    assert_eq!(end_of(after).await, PartitionKeyOfferEnd::Keep);
}

/// A report that a step of the unit would hold back, and the unit's input with it, ends the claim
/// unless a record waits for it.
#[nervix_primitives::test]
async fn an_offered_claim_gives_way_to_a_step_of_the_unit_unless_a_record_waits() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let offer = claims.offer(&beta);
    let answered = claims.answered_claim().await;
    assert!(claims.give_way(answered).is_none());
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    assert_eq!(unit.counts(), Some(NOTHING));

    let _offer = claims.offer(&beta);
    assert!(claims.admit(&beta, 20).is_none());
    let answered = claims.answered_claim().await;
    assert!(
        claims.give_way(answered).is_some(),
        "the report a record waits for is taken once the step ended"
    );
}

/// A unit takes no offer of another epoch, starts no second claim for a key it claims already, and
/// lets a holder forget the leftover copy of a key that runs here.
#[nervix_primitives::test]
async fn an_offer_that_needs_no_claim_starts_none() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let (offered, ended) = offer_in(unit.transition.epoch.next(), &beta);
    claims.take(offered);
    assert!(ended.await.is_err(), "the unit takes no key of that epoch");
    assert_eq!(unit.counts(), Some(NOTHING));

    assert!(claims.admit(&beta, 20).is_none());
    let offer = claims.offer(&beta);
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);

    let instances = unit.restored_branches(&[(&beta, INCARNATION)]).await;
    let mut claims = DrivenClaims::begin(&unit, instances);
    let offer = claims.offer(&beta);
    assert_eq!(
        end_of(offer).await,
        PartitionKeyOfferEnd::Keep,
        "a restored unit settles its leftover copies itself first"
    );
}

/// A planned move waits for an offered claim as it does for one that input waits for, so what it
/// captures has every key an offer brought.
#[nervix_primitives::test]
async fn a_planned_move_waits_until_an_offered_claim_has_ended() {
    let beta = tenant("beta");
    let (unit, _partition) = unit_using(&[&beta]);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let offer = claims.offer(&beta);
    assert!(
        unit.begin_planned_move().is_none(),
        "the unit claims the key"
    );

    claims.install_offered().await;
    assert_eq!(end_of(offer).await, PartitionKeyOfferEnd::Keep);
    let planned_move = unit
        .begin_planned_move()
        .expect("nothing is left to wait for once the claim has ended");
    assert!(
        claims.instances.contains_key(&Some(beta)),
        "the move captures the unit with the key"
    );
    planned_move.give_up();
}

/// The unit's task takes no key while a planned move holds the unit frozen, and takes it once the
/// move is given up.
#[nervix_primitives::test]
async fn a_unit_frozen_by_a_planned_move_takes_no_offered_key() {
    let beta = tenant("beta");
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let input = RelayBroadcast::with_capacity(nonzero_ext::nonzero!(4usize));
    let processor = unit.start(&input).await;
    let planned_move = unit
        .begin_planned_move()
        .expect("an idle unit has no work its move waits for");
    let ended = unit.offer(&processor, &beta).await;
    assert!(
        timeout(WAIT, ended)
            .await
            .expect("the unit answers")
            .is_err(),
        "a frozen unit takes no key"
    );

    planned_move.give_up();
    let ended = unit.offer(&processor, &beta).await;
    assert_eq!(
        end_of(ended).await,
        PartitionKeyOfferEnd::Keep,
        "the unit took the key up, and its claim failed without a holder"
    );
    processor.discard().await;
}

/// The unit's task takes no key while its domain is paused, and takes it once the domain runs.
#[nervix_primitives::test]
async fn a_unit_of_a_paused_domain_takes_no_offered_key() {
    let beta = tenant("beta");
    // Without an installed execution the unit binds the clock its domain's status reaches.
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    drop(unit.runtime.inner.executions.remove(&unit.domain));
    let input = RelayBroadcast::with_capacity(nonzero_ext::nonzero!(4usize));
    let processor = unit.start(&input).await;
    let set_status = |status| {
        let state = nervix_models::DomainState {
            status,
            ..unpaced_domain_state(unit.domain.as_str())
        };
        unit.runtime
            .sync_domains(&BTreeMap::from([(unit.domain.clone(), state)]));
    };
    set_status(nervix_models::DomainStatus::Paused);
    let ended = unit.offer(&processor, &beta).await;
    assert!(
        timeout(WAIT, ended)
            .await
            .expect("the unit answers")
            .is_err(),
        "a paused unit takes no key"
    );
    set_status(nervix_models::DomainStatus::Running);
    let ended = unit.offer(&processor, &beta).await;
    assert_eq!(
        end_of(ended).await,
        PartitionKeyOfferEnd::Keep,
        "the unit took the key up, and its claim failed without a holder"
    );
    processor.discard().await;
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_key_demand_tests.rs"]
mod key_demands;
