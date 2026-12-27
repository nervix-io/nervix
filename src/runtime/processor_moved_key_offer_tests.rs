//! Which list of its branches a processor unit's node gives the unit's replicas as keys move.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the list a replica gets when it asks for one: a list saved for an installed
//!   claim at once, a settled forget promptly when every removed key's claimant is replicated,
//!   and an older input's forget at the unit's next regular snapshot.
//! - **Depends on.** The driven moves and the running holder of the forget tests, the production
//!   saves, and the answer of the unit's node to a replica's question.
//! - **Must not know.** What a replica does with a list, or how an offer of one travels between
//!   nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// How often the units of these tests save their list where a test waits for that.
const SNAPSHOTS_SOON: Duration = Duration::from_millis(200);

/// The list of branches a unit's node gives a replica.
#[derive(Debug, Clone, PartialEq, Eq)]
struct GivenList {
    revision: u64,
    branches: BTreeSet<String>,
}

impl RepartitionedUnit {
    /// What the unit's node answers a replica that asks for a list later than `after`.
    async fn list_for_replica(&self, after: Option<u64>) -> Option<GivenList> {
        let source = self
            .runtime
            .capture_state_checkpoint(&self.lifecycle_placement(), after)
            .await
            .expect("the unit's node answers the replica")?;
        let (list, _charge) = self
            .runtime
            .read_in_process(source)
            .await
            .expect("the replica reads the list it is given");
        Some(GivenList {
            revision: list.lsm,
            branches: lifecycle_branches(&list.payload),
        })
    }

    /// Waits until the unit's node gives a replica the list that names exactly `keys`.
    async fn until_replicas_get(&self, keys: &[&BranchKey]) {
        let expected = named_branches(keys);
        timeout(WAIT, async {
            loop {
                let given = self.list_for_replica(None).await;
                if given.map(|list| list.branches) == expected {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the unit tells its replicas of its list");
    }
}

impl DrivenClaims<'_> {
    /// Saves the unit's list as its loop does at its regular interval, where it changed since the
    /// loop saved `persisted`.
    fn snapshot(&mut self, persisted: &mut u64) {
        persist_branch_lru_snapshot(
            &self.unit.runtime,
            &self.unit.domain,
            &self.template,
            &self.instances,
            persisted,
        )
        .expect("the unit's regular snapshot stores its list");
        self.observe_stored(*persisted);
    }
}

/// An older record may resume after a local save, before the claimant's replicas have the
/// branch. Its local save makes no offer; the later settlement makes one after the claimant's
/// replicas have the branch.
#[nervix_primitives::test]
async fn an_older_input_offers_a_processor_removal_after_its_claim_settles() {
    let holder = Holder::start(SNAPSHOTS_LATER).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    let before = holder.unit.list_for_replica(None).await;

    let request = holder.forget_with_confirmation(
        &[&beta],
        nervix_interconnect::PartitionForgetConfirmation::Stored,
    );
    assert_eq!(
        answer_of(request).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&zeta, &gamma]));
    assert_eq!(
        holder
            .unit
            .list_for_replica(before.as_ref().map(|offered| offered.revision))
            .await,
        None,
        "an older input's local save does not offer the removal"
    );

    let settlement = holder.forget_with_confirmation(
        &[&beta],
        nervix_interconnect::PartitionForgetConfirmation::Replicated,
    );
    assert_eq!(
        answer_of(settlement).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    let offered = holder
        .unit
        .list_for_replica(before.as_ref().map(|offered| offered.revision))
        .await
        .expect("settlement offers a safe removal before the periodic snapshot");
    assert_eq!(Some(offered.branches), named_branches(&[&zeta, &gamma]));
    holder.processor.stop().await;
}

/// One lifecycle lists every branch. Settling another key cannot promptly offer an older record's
/// removal while that key's claimant may still lack a recoverable replica.
#[nervix_primitives::test]
async fn settling_another_key_does_not_promptly_offer_an_older_records_processor_removal() {
    let holder = Holder::start(SNAPSHOTS_LATER).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    let before = holder.unit.list_for_replica(None).await;

    let older = holder.forget_with_confirmation(
        &[&beta],
        nervix_interconnect::PartitionForgetConfirmation::Stored,
    );
    assert_eq!(
        answer_of(older).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    let settled = holder.forget_with_confirmation(
        &[&zeta],
        nervix_interconnect::PartitionForgetConfirmation::Replicated,
    );
    assert_eq!(
        answer_of(settled).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&gamma]));
    assert_eq!(
        holder
            .unit
            .list_for_replica(before.as_ref().map(|offered| offered.revision))
            .await,
        None,
        "the holder must not offer a list that also removes the older record's key"
    );
    holder.processor.stop().await;
}

/// A replica drops its copy of a key's state with the first list that no longer names the key. The
/// unit that took the key over has the state on every replica of its own before it asks for the
/// forget, so nothing waits for the holder's replicas to drop theirs. The list a holder saves to
/// confirm an older input's forget stays with the holder's node until its claimant is replicated,
/// and the replicas otherwise hear of it with the holder's next regular snapshot.
#[nervix_primitives::test]
async fn replicas_hear_of_a_forgotten_key_with_the_holders_next_regular_snapshot() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    let mut restored = unit
        .restored_branches(&[(&beta, 1), (&zeta, 2), (&gamma, 4)])
        .await;
    restored.set_version(5);
    let mut holder = DrivenClaims::begin(&unit, restored);
    let mut persisted = 0;
    holder.snapshot(&mut persisted);
    let told = unit
        .list_for_replica(None)
        .await
        .expect("a regular snapshot tells the replicas of the list");
    assert_eq!(
        Some(told.branches.clone()),
        named_branches(&[&beta, &zeta, &gamma])
    );

    for (forgotten, left) in [(&beta, vec![&zeta, &gamma]), (&zeta, vec![&gamma])] {
        let stored = holder
            .forget_with_confirmation(
                forgotten,
                nervix_interconnect::PartitionForgetConfirmation::Stored,
            )
            .await;
        holder.store_owed();
        holder.saved().await;
        assert_eq!(unit.stored(), named_branches(&left));
        assert_eq!(
            stored.reached().now_or_never(),
            Some(true),
            "the forget waits for the holder's store alone"
        );
        assert_eq!(
            unit.list_for_replica(Some(told.revision)).await,
            None,
            "a replica hears of a forgotten key before the holder's regular snapshot"
        );
        assert_eq!(unit.list_for_replica(None).await, Some(told.clone()));
    }

    holder.snapshot(&mut persisted);
    let told_next = unit
        .list_for_replica(Some(told.revision))
        .await
        .expect("a regular snapshot tells the replicas what changed since the one before");
    assert_eq!(Some(told_next.branches), named_branches(&[&gamma]));
}

/// A replica takes a claimed key's state only once a list names the key. So the replicas get the
/// list a claim waits for as soon as it is saved.
#[nervix_primitives::test]
async fn replicas_get_the_list_saved_for_an_installed_claim_at_once() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let beta = tenant("beta");
    assert!(claims.admit(&beta, 20).is_none());
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.install(&beta, 4).await;
    assert_eq!(unit.list_for_replica(None).await, None);

    claims.store_owed();
    claims.saved().await;
    let given = unit
        .list_for_replica(None)
        .await
        .expect("the replicas get the list that names the claimed key");
    assert_eq!(Some(given.branches), named_branches(&[&beta]));
}

/// A claimant that starts again asks the holders that still name its keys to forget them, once it
/// saved a list that names those keys. Its replicas get that list too, as they get one that an
/// installed claim waits for.
#[nervix_primitives::test]
async fn replicas_get_the_list_a_claimant_saves_before_it_repeats_a_forget() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let restored = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, restored);
    claims.failed_catalog_read().await;
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));

    claims.store_owed();
    claims.saved().await;
    let given = unit
        .list_for_replica(None)
        .await
        .expect("the replicas get the list the repeated forget waits for");
    assert_eq!(Some(given.branches), named_branches(&[&beta]));
    claims.asked_to_forget(&beta).await;
}

/// A list that is too large for a save beside the unit's loop waits for the unit's regular
/// snapshot. An installed claim brings that snapshot forward, because the input of its key waits.
/// A forget does not: the snapshot tells the replicas that the key is gone, and no sooner than its
/// interval has them hear of it.
#[nervix_primitives::test]
async fn a_list_too_large_for_its_own_save_brings_the_snapshot_forward_only_for_a_claim() {
    let oversized = || {
        Some(LifecycleSaveEnd::Oversized(Report::new(
            BranchLruSnapshotError::Encode { entries: 1 },
        )))
    };
    let [beta, gamma] = ["beta", "gamma"].map(tenant);

    let holding = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let restored = holding.restored_branches(&[(&beta, 1), (&gamma, 4)]).await;
    let mut holder = DrivenClaims::begin(&holding, restored);
    let mut forgotten = std::pin::pin!(
        holder
            .forget_with_confirmation(
                &beta,
                nervix_interconnect::PartitionForgetConfirmation::Stored,
            )
            .await
            .reached()
    );
    holder.store_owed();
    // The save ends before it has begun to write, and the unit learns why.
    holder.save = ClaimedLifecycleSave::default();
    let snapshot_due = holder.moves.lifecycle_saved(
        &holding.runtime,
        &holding.domain,
        oversized(),
        &holder.instances,
    );
    assert!(
        !snapshot_due,
        "a forget has the replicas hear of it before the regular snapshot is due"
    );
    assert_eq!(forgotten.as_mut().now_or_never(), None);
    holder.snapshot(&mut 0);
    assert_eq!(forgotten.now_or_never(), Some(true));

    let claiming = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&claiming, ProcessorBranches::new());
    assert!(claims.admit(&beta, 20).is_none());
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.install(&beta, 4).await;
    claims.store_owed();
    claims.save = ClaimedLifecycleSave::default();
    let snapshot_due = claims.moves.lifecycle_saved(
        &claiming.runtime,
        &claiming.domain,
        oversized(),
        &claims.instances,
    );
    assert!(
        snapshot_due,
        "the input of a claimed key waits for the regular snapshot"
    );
}

/// A unit that starts again in the process it ran in goes on from the list its node holds, and its
/// replicas may not have been told of that one yet. They are told with the unit's first regular
/// snapshot, as they would have been without the restart, although nothing changed since.
#[nervix_primitives::test]
async fn a_unit_that_starts_again_tells_its_replicas_of_the_list_it_goes_on_from() {
    let unit = holding_unit(SNAPSHOTS_SOON);
    let [beta, gamma] = ["beta", "gamma"].map(tenant);
    unit.store_crashed_holder().await;
    let mut restored = unit.restored_branches(&[(&beta, 3), (&gamma, 4)]).await;
    restored.set_version(5);
    let mut holder = DrivenClaims::begin(&unit, restored);
    holder.snapshot(&mut 0);
    let stored = holder
        .forget_with_confirmation(
            &beta,
            nervix_interconnect::PartitionForgetConfirmation::Stored,
        )
        .await;
    holder.store_owed();
    holder.saved().await;
    assert_eq!(stored.reached().now_or_never(), Some(true));
    drop(holder);
    assert_eq!(unit.stored(), named_branches(&[&gamma]));
    let given = unit
        .list_for_replica(None)
        .await
        .expect("the replicas were told of a list before the forget");
    assert_eq!(
        Some(given.branches),
        named_branches(&[&beta, &gamma]),
        "a replica hears of a forgotten key before the holder's regular snapshot"
    );

    let restarted = Holder::run(unit).await;
    assert_eq!(restarted.runs().await, named_branches(&[&gamma]));
    restarted.unit.until_replicas_get(&[&gamma]).await;
    restarted.processor.stop().await;
}

/// After its server crashed a unit goes on from the stored list alone. That one may lack a key the
/// replicas still name, because the unit stored it to confirm the key's forget and crashed before it
/// told them. So a partition tells its replicas of its list with its first regular snapshot after
/// such a start, although nothing changed since. It does so outside a partition transition too,
/// because the one the key moved in may have ended before the crash.
#[nervix_primitives::test]
async fn a_restarted_partition_tells_its_replicas_of_its_list_with_its_first_regular_snapshot() {
    let holder = Holder::start(SNAPSHOTS_SOON).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    holder
        .unit
        .until_replicas_get(&[&beta, &zeta, &gamma])
        .await;
    holder.processor.stop().await;

    let mut unit = holding_unit(SNAPSHOTS_SOON);
    unit.end_transition();
    unit.store_crashed_unit(&gamma).await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit
        .fixture
        .start(&unit.runtime, &unit.domain, &input, Vec::new());
    let running = timeout(WAIT, async {
        loop {
            // The unit names no branch before it restored them.
            if let Ok(branches) = processor.inspected_branches().await {
                return branches;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the unit restores its branches");
    assert_eq!(running, [Some(gamma.clone())]);
    unit.until_replicas_get(&[&gamma]).await;
    processor.stop().await;
}

/// The replicas of a unit that moved to another node were told of its list by the node it left, so
/// they are not told again. In a partition transition, that node may have gone before they
/// confirmed the keys the unit took over, and the units those keys came from keep them until they
/// do. So the unit tells its replicas of the list it moved with in its first regular snapshot,
/// although nothing changed since.
#[nervix_primitives::test]
async fn a_unit_that_moved_during_a_transition_tells_its_replicas_of_the_list_it_moved_with() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_SOON);
    let beta = tenant("beta");
    unit.store_crashed_unit(&beta).await;
    let list = unit.lifecycle_placement();
    let moved = unit
        .runtime
        .stored_runtime_state_snapshot(&list)
        .expect("the state store reads the list")
        .expect("the unit's list is stored");
    unit.runtime.leave_moved_copy(&list, &moved);

    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    unit.until_replicas_get(&[&beta]).await;
    processor.stop().await;
}

/// Only a unit that other units may have had forget keys can have stored a list its replicas were
/// not told of. Any other one goes on without another write of a list that has not changed.
#[nervix_primitives::test]
async fn only_a_unit_that_may_have_given_keys_away_tells_its_restored_list_again() {
    let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    assert!(unit.fixture.template.may_have_given_keys_away());
    unit.end_transition();
    let mut template = unit.fixture.template.clone();
    assert!(
        template.may_have_given_keys_away(),
        "the transition may have ended since the unit saved its list last"
    );

    template.owner = NodeUnitRef::new(template.owner.node.clone(), Unit::SINGLE);
    assert!(!template.may_have_given_keys_away());
    template.partition_transition = Some(unit.transition.clone());
    assert!(
        template.may_have_given_keys_away(),
        "a parametrizer that gets more partitions than one has its only unit give keys away"
    );
}
