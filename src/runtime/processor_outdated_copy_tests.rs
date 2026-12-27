//! What a unit does with its copy of a key that a change of the partition count moves to it, once
//! its node comes back in the middle of that change.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a unit whose partition another node owns: which copy it leaves out as it
//!   comes back and which it goes on with, that neither waits for an owner's word, and which copy
//!   it ends once the owners of the partitions confirmed their lists.
//! - **Depends on.** The partitioned window unit of the claim settlement tests, the production unit
//!   loop and partition moves, and a partition's owner on another node that answers only when a
//!   test has it do so.
//! - **Must not know.** How an owner finds out what a node missed, or how a key's state travels
//!   between units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// The lifetime of each key a restarted claimant has a copy of, which the key keeps in whichever
/// unit holds it.
const LIFETIME: u64 = 4;

/// The change of the partition count in the middle of which the claimant's node comes back.
fn present_change() -> PartitionEpochNumber {
    PartitionEpochNumber::FIRST.next()
}

/// The claimant on a node that crashed while the unit held windows of keys the previous partition
/// count placed in the holder, each with one row of latency 10. Either the claimant took them over
/// from there, or its copies are left over from before an earlier change of the count.
struct RestartedClaimant {
    unit: RepartitionedUnit,
    /// The owner of the claimant's partition, on another node.
    owner: SilentOwner,
    partition: TestBranchPartition,
    /// The other partitions, the holder's among them. Their owner is never there.
    others: BTreeMap<Unit, TestBranchPartition>,
    input: RelayBroadcast<RelayRecordBatch>,
}

impl RestartedClaimant {
    /// The claimant that stored a list naming `keys` in the partition transition `stored_during`,
    /// or outside any, on a node whose list of the unit's partition names `listed`.
    async fn storing(
        stored_during: Option<PartitionEpochNumber>,
        keys: &[&BranchKey],
        listed: &[&BranchKey],
    ) -> Self {
        let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
        unit.store_crashed_unit_during(stored_during, keys).await;
        let owner = SilentOwner::beside(&unit.runtime).await;
        let partition = unit.follow_partition_of(owner.node.clone());
        partition.replace(1, lifetimes_of(listed));
        let others = unit.follow_other_partitions(&named("node-3"));
        Self {
            unit,
            owner,
            partition,
            others,
            input: RelayBroadcast::with_capacity(nonzero_capacity(4)),
        }
    }

    /// The claimant that had claimed `keys` in the present transition, on a node whose list of the
    /// unit's partition names `listed`.
    async fn claimed(keys: &[&BranchKey], listed: &[&BranchKey]) -> Self {
        Self::storing(Some(present_change()), keys, listed).await
    }

    /// Starts the unit's task. Unlike [`RepartitionedUnit::start`], it does not wait for the unit's
    /// restore.
    fn start(&self) -> RunningProcessor {
        let unit = &self.unit;
        unit.fixture
            .start_in_transition(&unit.runtime, &unit.domain, &self.input)
    }

    /// Hands the unit one row of `key` and returns how its acknowledgement will end.
    async fn send(&self, key: &BranchKey, latency: i64) -> AckCompletion {
        self.unit.send(&self.input, key, latency).await
    }
}

/// `keys`, each as a list names it.
fn lifetimes_of(keys: &[&BranchKey]) -> Vec<(BranchKey, u64)> {
    keys.iter().map(|key| ((*key).clone(), LIFETIME)).collect()
}

/// The unit gave `beta` away in an earlier change of the count, and its node crashed before it
/// stored that. The partition took the key over again since, so its list names the very lifetime
/// the copy has. The unit stored its own list before this change, so it leaves the copy out all the
/// same, without asking anybody, and the key's input claims the newest state from the holder.
#[nervix_primitives::test]
async fn an_outdated_copy_stays_out_although_its_partitions_list_names_it() {
    let beta = tenant("beta");
    for stored_during in [None, Some(PartitionEpochNumber::FIRST)] {
        let claimant = RestartedClaimant::storing(stored_during, &[&beta], &[&beta]).await;
        let processor = claimant.start();
        let completion = claimant.send(&beta, 20).await;

        processor.until_it_runs(&[]).await;
        report_catalog(&processor, &[&beta]).await;
        claimant.unit.until_counts(ONE_CLAIM).await;
        processor.stop().await;
        assert!(
            matches!(ack_outcome(completion).await, AckOutcome::NoAck(_)),
            "no copy the unit had took the input, which waits for the state its holder has"
        );
        assert!(!claimant.owner.was_asked_about_its_table());
        assert_eq!(
            (claimant.unit.stored(), claimant.unit.stored_during()),
            (named_branches(&[]), Some(present_change())),
            "the list the unit stores in this change lacks the key"
        );
    }
}

/// The unit claimed `beta` before its node crashed, and the node may have missed that the partition
/// had taken the key over. Its list then lacks the key as it would lack one that ended. The unit
/// stored its own list in this change, so it goes on with the copy at once, whatever the node's
/// list says, and while nobody says whether that is current.
#[nervix_primitives::test]
async fn a_claimed_copy_comes_back_before_any_owner_answers() {
    let beta = tenant("beta");
    let listed: [&[&BranchKey]; 2] = [&[], &[&beta]];
    for listed in listed {
        let mut claimant = RestartedClaimant::claimed(&[&beta], listed).await;
        let processor = claimant.start();
        claimant.owner.until_asked_about_its_table().await;
        processor
            .until_it_runs(&[(Some(beta.clone()), LIFETIME)])
            .await;
        processor.stop().await;
        assert_eq!(
            claimant.unit.stored(),
            named_branches(&[&beta]),
            "the unit's last list still names the key"
        );
    }
}

/// The owner that took both keys over was lost for good before any replica of its list had them.
/// The next owner starts from a list without them, and takes `beta` over again from the former
/// partition, which still lists it. The holder may have forgotten the key's state by now, so the
/// unit goes on with its copy. The branch of `zeta` ended meanwhile. No partition lists it, so the
/// unit ends that copy.
#[nervix_primitives::test]
async fn a_claimed_copy_goes_on_while_only_its_former_partition_lists_it() {
    let [beta, zeta] = ["beta", "zeta"].map(tenant);
    let mut claimant = RestartedClaimant::claimed(&[&beta, &zeta], &[&beta, &zeta]).await;
    claimant.owner.take_activity();
    let processor = claimant.start();
    let both = [(Some(beta.clone()), LIFETIME), (Some(zeta), LIFETIME)];
    claimant.owner.until_asked_about_its_table().await;
    processor.until_it_runs(&both).await;

    claimant.partition.receive_complete_table(9, []).await;
    processor.until_it_runs(&both).await;

    // The other owners confirm their tables for both rounds of the unit's question, so the unit
    // drops `zeta` while keeping `beta` (which only its former partition still lists).
    timeout(WAIT, async {
        loop {
            for (unit, other) in &claimant.others {
                if *unit == HOLDER {
                    other
                        .receive_complete_table(2, lifetimes_of(&[&beta]))
                        .await;
                } else {
                    other.receive_complete_table(2, []).await;
                }
            }
            claimant.partition.receive_complete_table(10, []).await;
            if processor.inspected_branches().await.ok().as_deref() == Some(&[Some(beta.clone())]) {
                return;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the unit drops zeta once every partition confirms its table and keeps beta");
    processor
        .until_it_runs(&[(Some(beta.clone()), LIFETIME)])
        .await;

    // The next owner has taken the key over again, and the former partition has forgotten it.
    claimant.partition.replace(11, lifetimes_of(&[&beta]));
    claimant.others[&HOLDER].replace(3, []);
    let completion = claimant.send(&beta, 20).await;
    claimant.unit.until_window_holds(&beta, &[10, 20]).await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    processor.stop().await;
}

/// A plan that installs the partition anew waits until the unit has handed its branches over, and may
/// install the partition only after that. The unit first takes the input it still has. Neither waits
/// until the partition's owner confirmed its list, which may not happen before that plan is in place.
#[nervix_primitives::test]
async fn a_claimed_copy_is_handed_over_before_its_list_is_confirmed() {
    let beta = tenant("beta");
    let mut claimant = RestartedClaimant::claimed(&[&beta], &[&beta]).await;
    claimant.owner.take_activity();
    let processor = claimant.start();
    let completion = claimant.send(&beta, 20).await;
    claimant.owner.until_asked_about_its_table().await;

    let handed_over = processor.handoff().await;
    let mut lifetimes = Vec::new();
    for branch in &handed_over {
        lifetimes.push((branch.key.clone(), branch.incarnation));
    }
    assert_eq!(lifetimes, [(Some(beta.clone()), LIFETIME)]);
    claimant.unit.until_window_holds(&beta, &[10, 20]).await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
}
