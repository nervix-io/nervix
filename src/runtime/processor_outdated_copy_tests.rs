//! What a unit does with its copy of a key that another unit may hold in a newer state, on a node
//! that follows the unit's partition.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a unit that brings such a copy back while another node owns its partition:
//!   that it takes no input as long as its node's list may lack the claim of the key, which copy it
//!   ends and which it goes on with once the owner confirmed the list, and what ends the wait when
//!   the owner no longer can or this node follows it no longer.
//! - **Depends on.** The partitioned window unit of the claim settlement tests, the production unit
//!   loop and partition moves, and a partition's owner on another node that answers only when a
//!   test has it do so.
//! - **Must not know.** How an owner finds out what a node missed, or how a key's state travels
//!   between units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::BranchDecisionKind;

use super::*;

/// The lifetime of `beta`, which the key keeps in whichever unit holds it.
const LIFETIME: u64 = 4;

/// The claimant on a node that crashed while the unit held the window of `beta`, with one row of
/// latency 10. The partition count placed the key in the holder before, so either the claimant took
/// `beta` over from there, or its copy is left over from before an earlier change of the count.
struct RestartedClaimant {
    unit: RepartitionedUnit,
    /// The owner of the claimant's partition, on another node.
    owner: SilentOwner,
    partition: TestBranchPartition,
    /// The holder's partition. Its owner is never there, and nothing the claimant decides about its
    /// own keys waits for that owner.
    _holder: TestBranchPartition,
    beta: BranchKey,
    input: RelayBroadcast<RelayRecordBatch>,
}

impl RestartedClaimant {
    /// The claimant on a node whose list of the unit's partition names `listed`.
    async fn knowing(listed: impl IntoIterator<Item = (BranchKey, u64)>) -> Self {
        let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
        let beta = tenant("beta");
        unit.store_crashed_unit(&beta).await;
        let owner = SilentOwner::beside(&unit.runtime).await;
        let partition = unit.follow_partition_of(owner.node.clone());
        partition.replace(1, listed);
        let holder = unit.runtime.install_test_branch_partition_of_epoch(
            &unit.domain,
            &unit.transition.parametrizer,
            HOLDER,
            unit.transition.epoch,
            named("node-3"),
        );
        Self {
            unit,
            owner,
            partition,
            _holder: holder,
            beta,
            input: RelayBroadcast::with_capacity(nonzero_capacity(4)),
        }
    }

    /// Starts the unit's task. Unlike [`RepartitionedUnit::start`], it does not wait for the unit's
    /// restore, which may itself wait for the partition's owner.
    fn start(&self) -> RunningProcessor {
        let unit = &self.unit;
        unit.fixture
            .start_in_transition(&unit.runtime, &unit.domain, &self.input)
    }

    /// Hands the unit one row of `beta` and returns how its acknowledgement will end.
    async fn send(&self, latency: i64) -> AckCompletion {
        self.unit.send(&self.input, &self.beta, latency).await
    }
}

/// The unit gave `beta` away in an earlier change of the count, and its node crashed before it
/// stored that. The list lacks the key, and the partition takes the key over from the holder's while
/// its owner is still asked about the list. From then on the list names the very lifetime the copy
/// has. The unit knew the list before, so it ends the copy all the same, and the key's input, which
/// waited for that, claims the newest state from the holder.
#[nervix_primitives::test]
async fn an_outdated_copy_ends_although_the_partition_takes_its_key_over_meanwhile() {
    let mut claimant = RestartedClaimant::knowing([]).await;
    let beta = claimant.beta.clone();
    let processor = claimant.start();
    let completion = claimant.send(20).await;
    claimant.owner.until_asked_about_its_table().await;

    claimant
        .partition
        .publish(2, [(beta.clone(), LIFETIME, BranchDecisionKind::Create)]);
    claimant.owner.confirm_table();
    processor.until_it_runs(&[]).await;
    report_catalog(&processor, &[&beta]).await;
    claimant.unit.until_counts(ONE_CLAIM).await;
    processor.stop().await;
    assert!(
        matches!(ack_outcome(completion).await, AckOutcome::NoAck(_)),
        "no copy the unit had took the input, which waits for the state its holder has"
    );
}

/// The unit claimed `beta` before its node crashed, and the node missed that the partition had taken
/// the key over. So its list lacks this key as well. The owner brings the node the complete list
/// before it confirms it. That one names the key, and the unit goes on with its copy, which nobody
/// else has any more.
#[nervix_primitives::test]
async fn a_claimed_copy_goes_on_although_the_nodes_list_missed_its_claim() {
    let mut claimant = RestartedClaimant::knowing([]).await;
    let beta = claimant.beta.clone();
    claimant.owner.take_activity();
    let processor = claimant.start();
    let completion = claimant.send(20).await;
    claimant.owner.until_asked_about_its_table().await;

    claimant
        .partition
        .receive_complete_table(5, [(beta.clone(), LIFETIME)])
        .await;
    processor
        .until_it_runs(&[(Some(beta.clone()), LIFETIME)])
        .await;
    claimant.unit.until_window_holds(&beta, &[10, 20]).await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    processor.stop().await;
}

/// A list that names the copy, however outdated it is, shows that the unit claimed the key. The unit
/// goes on with it at once, and its owner never says whether the list is current.
#[nervix_primitives::test]
async fn a_copy_the_nodes_list_names_waits_for_no_confirmation() {
    let claimant = RestartedClaimant::knowing([(tenant("beta"), LIFETIME)]).await;
    claimant.owner.take_activity();
    let processor = claimant.start();
    let completion = claimant.send(20).await;

    claimant
        .unit
        .until_window_holds(&claimant.beta, &[10, 20])
        .await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    processor.stop().await;
}

/// Nobody can confirm the list once its owner's node is gone, and the plan that names the next owner
/// may itself wait for this unit. An unconfirmed list ends nothing, so the unit goes on with its
/// copy.
#[nervix_primitives::test]
async fn a_copy_waits_for_no_owner_that_left() {
    let mut claimant = RestartedClaimant::knowing([]).await;
    let processor = claimant.start();
    claimant.owner.until_asked_about_its_table().await;

    claimant.owner.leave();
    processor
        .until_it_runs(&[(Some(claimant.beta.clone()), LIFETIME)])
        .await;
    processor.stop().await;
}

/// A plan installs the partition anew on this node, and then waits until the unit has handed its
/// branches over. The unit first takes the input it still has, and that waits for the unit's copy.
/// So the copy waits no longer for the owner this node followed before the plan.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_handover_waits_for_no_owner_the_node_no_longer_follows() {
    let mut claimant = RestartedClaimant::knowing([]).await;
    let runtime = claimant.unit.runtime.clone();
    let faults = &runtime.inner.fault_injection;
    let entity = claimant
        .unit
        .fixture
        .template
        .owner
        .node
        .in_domain(&claimant.unit.domain);
    faults.observe_processor_restore_input_drain(entity.clone());
    let processor = claimant.start();
    let completion = claimant.send(20).await;
    claimant.owner.until_asked_about_its_table().await;

    let handing_over = nervix_primitives::task::spawn(processor.handoff());
    timeout(WAIT, faults.wait_for_processor_restore_input_drain(&entity))
        .await
        .expect("the handover reaches the input that waits for the unit's restore");
    claimant.owner.take_activity();
    let _next = runtime
        .install_test_branch_partition_anew(&claimant.partition, [(tenant("beta"), LIFETIME)]);
    let handed_over = timeout(WAIT, handing_over)
        .await
        .expect("the handover waits for the partition's former service no longer")
        .expect("the handover joins");

    let mut lifetimes = Vec::new();
    for branch in &handed_over {
        lifetimes.push((branch.key.clone(), branch.incarnation));
    }
    assert_eq!(lifetimes, [(Some(claimant.beta.clone()), LIFETIME)]);
    claimant
        .unit
        .until_window_holds(&claimant.beta, &[10, 20])
        .await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
}
