//! How a processor unit takes over a key whose holder waits for it to do so.
//!
//! After a topic grew, a record can arrive in the partition its key left, while the unit there still
//! has the branch that another partition took over. That unit lets the record wait, and demands that
//! the branch's new unit takes the branch over now.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what a demand does at the unit it reaches: when the key is not there yet,
//!   when the unit restored it, claims it already for a record or an offer, or has settled it; and
//!   of the request that then has the holder forget the key.
//! - **Depends on.** The driven claims and the repartitioned unit of the claim settlement tests, the
//!   offers of the key offer tests, and a second node that runs the holder.
//! - **Must not know.** When a holder demands a key, or how a demand travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    InterconnectRequest, PartitionTransitionAnswer, PartitionTransitionRequest,
    PartitionTransitionResponse, ProcessorClaimRequest, ProcessorForgetRequest, Transport,
};
use nervix_models::CheckpointLineage;

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        partition_key_handover::DemandedKey,
        processor_partition_moves::TakenOffer,
        test_fixtures::{attach_loopback_cluster_over, inherited_tenant_key},
    },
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

/// The node beside the claimant's, which runs the holder. It forgets every key it is asked to
/// forget, and has nothing to release.
struct HolderBeside {
    /// The name of each request that asked for a forget, in the order they arrived.
    forgets: mpsc::UnboundedReceiver<&'static str>,
    /// Kept so that the node's listener stays up as long as the test runs.
    _transport: Transport,
}

impl HolderBeside {
    /// Moves the holder of the keys `unit` claims to a node beside the unit's own.
    async fn of(unit: &RepartitionedUnit) -> Self {
        let authority = TestCertificateAuthority::generate();
        let here = named::<ClusterNodeName>("node-1");
        let beside = named::<ClusterNodeName>("node-2");
        let transport = authority.interconnect("test", &beside).await;
        let (names, forgets) = mpsc::unbounded_channel();
        Self::answer(&transport, &names, |ProcessorClaimRequest(step)| step);
        Self::answer(&transport, &names, |ProcessorForgetRequest(step)| step);
        let interconnect = authority.interconnect("test", &here).await;
        interconnect.register_outbound_target(beside.clone(), transport.local_addr().into());
        attach_loopback_cluster_over(&unit.runtime, &here, interconnect).await;
        let mut revision = test_execution_revision(&unit.domain, Vec::new());
        let entity = &unit.fixture.template.owner.node;
        place_test_units(&mut revision, entity, [HOLDER], &beside);
        install_test_domain_revision(
            &unit.runtime,
            &unit.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        unit.runtime.publish_unit_state_assignment(
            unit.lifecycle_placement().unit_ref(),
            unit_state_assignment(
                Some(CheckpointOwners {
                    primary: Some(here.clone()),
                    executors: BTreeSet::from([here]),
                    replicas: BTreeSet::new(),
                }),
                CheckpointLineage::new(0),
            ),
        );
        Self {
            forgets,
            _transport: transport,
        }
    }

    /// Has the node answer requests of type `M`, whose claim step `step_of` takes out, and send the
    /// name of each that asks for a forget to `names`.
    fn answer<M>(
        transport: &Transport,
        names: &mpsc::UnboundedSender<&'static str>,
        step_of: fn(M) -> PartitionTransitionRequest,
    ) where
        M: InterconnectRequest<Response = PartitionTransitionResponse>,
    {
        let names = names.clone();
        transport
            .register_handler::<M, _, _>(move |_context, request| {
                let answer = match step_of(request) {
                    PartitionTransitionRequest::Forget { .. } => {
                        names
                            .send(M::NAME)
                            .assured("the test reads the names as long as the node runs");
                        PartitionTransitionAnswer::Forgotten
                    }
                    PartitionTransitionRequest::Release { .. } => {
                        PartitionTransitionAnswer::Claim(PartitionClaimOutcome::NotHeld)
                    }
                    PartitionTransitionRequest::Locate { .. }
                    | PartitionTransitionRequest::CatalogShard { .. }
                    | PartitionTransitionRequest::Takeover { .. }
                    | PartitionTransitionRequest::ClaimStatus { .. } => {
                        panic!("a unit asks which keys another one holds in a request of its own")
                    }
                };
                std::future::ready(PartitionTransitionResponse { result: Ok(answer) })
            })
            .assured("the fixture registers each handler once");
    }

    /// Expects the separate request that settles a holder's replicas after its local save has
    /// released older input. Consume it before the next key asks the holder for its local forget.
    async fn settlement_after_local_save(&mut self) {
        let request = match timeout(WAIT, self.forgets.recv()).await {
            Ok(Some(request)) => request,
            Ok(None) => panic!("the holder stopped before replica settlement was requested"),
            Err(_) => {
                panic!("the claimant did not request replica settlement after the local save")
            }
        };
        assert_eq!(request, ProcessorForgetRequest::NAME);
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
            result: Ok(Some(LocatedKey::only_in(holder))),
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

    /// Takes the branch of `key`, whose lookup is under way, over from the holder, up to the point
    /// where the holder is asked to forget it. Returns the rows of the key that waited here.
    async fn take_over_demanded(&mut self, key: &BranchKey) -> Vec<i64> {
        self.find(key, HOLDER, None);
        self.install(key, INCARNATION).await;
        self.store_owed();
        self.saved().await;
        self.settle(key).await
    }

    /// Waits until `holder` has forgotten `key` alone, and returns the name of the request that
    /// asked for it.
    async fn forgotten_by(&mut self, holder: &mut HolderBeside, key: &BranchKey) -> &'static str {
        let forgotten = self.next_settlement().await;
        assert!(
            matches!(
                &forgotten,
                ClaimProgress::Forgotten { page, result: Ok(()) }
                    if *page == ForgetPage::of(key, HOLDER)
            ),
            "the key's holder is asked to forget it alone"
        );
        holder
            .forgets
            .try_recv()
            .expect("the holder takes a request before it answers it")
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

/// A unit that restarted with a branch from before the current epoch has the key again, and does
/// not know yet that it is its own. It finds that out on demand. The lookup has every other copy
/// forgotten.
#[nervix_primitives::test]
async fn a_restarted_unit_looks_a_demanded_key_up_and_keeps_it() {
    let new = NewUnit::new();
    let earlier = inherited_tenant_key("beta", 5, PartitionEpochNumber::FIRST);
    let restored = new.unit.restored_branches(&[(&earlier, INCARNATION)]).await;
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

/// A unit that restarted with a key already settled in the current epoch does not count it as
/// held outside its place, and a demand from a holder that still has an older copy immediately
/// asks that holder to forget it.
#[nervix_primitives::test]
async fn a_restarted_unit_with_a_current_epoch_key_asks_the_demanding_holder_to_forget_it() {
    let new = NewUnit::new();
    let restored = new
        .unit
        .restored_branches(&[(&new.beta, INCARNATION)])
        .await;
    let mut claims = DrivenClaims::begin(&new.unit, restored);
    assert_eq!(new.unit.counts(), Some(NOTHING));
    claims.demand(&new.beta);
    claims.asked_to_forget(&new.beta).await;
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

/// The holder's records run once it has forgotten the key, and until then its unit may take no other
/// input. So this forget must not wait behind the ones nothing waits for, and travels with the
/// releases, whether the holder's records came before, during or after the claim.
#[nervix_primitives::test]
async fn the_forget_that_a_holders_records_wait_for_travels_with_the_releases() {
    let new = NewUnit::new();
    let [alpha, gamma, delta] = ["alpha", "gamma", "delta"]
        .map(|name| inherited_tenant_key(name, 5, new.unit.transition.epoch));
    let keys = [&alpha, &new.beta, &gamma, &delta];
    new.partition
        .replace(2, keys.map(|key| (key.clone(), INCARNATION)));
    let mut holder = HolderBeside::of(&new.unit).await;
    let mut claims = new.claims();

    assert!(claims.admit(&alpha, 10).is_none());
    assert_eq!(claims.take_over_demanded(&alpha).await, vec![10]);
    assert_eq!(
        claims.forgotten_by(&mut holder, &alpha).await,
        ProcessorForgetRequest::NAME,
        "only the end of the change waits for this one"
    );

    claims.demand(&new.beta);
    assert_eq!(
        claims.take_over_demanded(&new.beta).await,
        Vec::<i64>::new()
    );
    assert_eq!(
        claims.forgotten_by(&mut holder, &new.beta).await,
        ProcessorClaimRequest::NAME,
        "the holder's records came before the claim"
    );
    holder.settlement_after_local_save().await;

    assert!(claims.admit(&gamma, 30).is_none());
    claims.demand(&gamma);
    assert_eq!(claims.take_over_demanded(&gamma).await, vec![30]);
    assert_eq!(
        claims.forgotten_by(&mut holder, &gamma).await,
        ProcessorClaimRequest::NAME,
        "the holder's records came while a record of this unit waited for the claim"
    );
    holder.settlement_after_local_save().await;

    claims.demand(&alpha);
    assert_eq!(
        claims.forgotten_by(&mut holder, &alpha).await,
        ProcessorClaimRequest::NAME,
        "the holder's records came after the claim"
    );
    holder.settlement_after_local_save().await;

    assert!(claims.admit(&delta, 40).is_none());
    assert_eq!(claims.take_over_demanded(&delta).await, vec![40]);
    assert_eq!(
        claims.forgotten_by(&mut holder, &delta).await,
        ProcessorForgetRequest::NAME,
        "no record waits in the holder any more"
    );
}
