//! What a holder's node offers the holder's replicas once a claim of one of its keys has settled.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the list that a holder saves for a settled forget: that every replica is
//!   offered it before the unit's next regular snapshot, that the replica's answer is what ends the
//!   forget, and which other key that the list leaves out keeps it from the replicas, and which one
//!   does not.
//! - **Depends on.** The running and the driven holder of the forget tests, the state assignments a
//!   node publishes, the confirmations it takes from replicas, and the interconnect's receiving
//!   end, which stands for the replica's node.
//! - **Must not know.** What a replica does with a list, or how a claimant finds, installs or
//!   settles a key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    BranchCheckpointCursor, ControlEnvelope, Envelope, IncomingEnvelopes,
    PartitionForgetConfirmation, ReplicaReadiness, StateReplicaReadiness, Transport,
};
use nervix_models::{ClusterNodeIncarnation, ClusterNodeName};

use super::{
    super::replica_confirmation::{HISTORY, LOCAL},
    *,
};
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        ReadinessSwitch,
        test_fixtures::{attach_loopback_cluster_over, connect_transports},
    },
};

/// The node that keeps a copy of the holder's state.
const REPLICA: &str = "node-2";

/// The run of that node, which it names with each word about whether it takes offers.
const REPLICA_RUN: ClusterNodeIncarnation = ClusterNodeIncarnation::new(1);

/// What the holder's node tells the replica's about the holder's branches.
#[derive(Debug)]
struct Word {
    /// The list to go by, or none while the replicas were offered no list.
    list: Option<u64>,
    /// How far the changes among the branches had come, unless the word is about the list alone.
    reached: Option<BranchCheckpointCursor>,
}

/// The running holder, and the node that keeps a copy of its state and hears over a real connection
/// what the holder's node tells it. That node only listens. A test gives its answers.
struct ReplicatedHolder {
    holder: Holder,
    transport: Transport,
    replica: Transport,
    told: IncomingEnvelopes,
}

impl ReplicatedHolder {
    /// Starts the holder that [`Holder::start`] describes with a copy of its state on [`REPLICA`].
    async fn start() -> Self {
        let unit = holding_unit(SNAPSHOTS_LATER);
        let [local, copying] = [LOCAL, REPLICA].map(named::<ClusterNodeName>);
        let authority = TestCertificateAuthority::generate();
        let transport = authority.interconnect("test", &local).await;
        let (replica, told) = authority.receiving_interconnect("test", &copying).await;
        connect_transports(&transport, &replica);
        transport.replace_live_nodes(&BTreeSet::from([local.clone(), copying]));
        attach_loopback_cluster_over(&unit.runtime, &local, transport.clone()).await;
        unit.assign(LOCAL, &[REPLICA], HISTORY);
        Self {
            holder: Holder::start_on(unit).await,
            transport,
            replica,
            told,
        }
    }

    /// The next word the replica's node hears about the holder's branches.
    async fn next_word(&mut self) -> Word {
        let list = self.holder.unit.lifecycle_placement().to_remote();
        loop {
            nervix_primitives::task::consume_budget().await;
            let received = self
                .told
                .recv()
                .await
                .expect("the replica's node listens as long as the test runs");
            match received.envelope {
                Envelope::Control(ControlEnvelope::BranchCheckpointsChanged(changed))
                    if changed.lifecycle == list =>
                {
                    return Word {
                        list: changed.lifecycle_lsm,
                        reached: Some(changed.catalog),
                    };
                }
                Envelope::Control(ControlEnvelope::StateCheckpointAvailable(offer))
                    if offer.placement == list =>
                {
                    return Word {
                        list: Some(offer.checkpoint.lsm()),
                        reached: None,
                    };
                }
                _ => {}
            }
        }
    }

    /// Waits until the replica's node was told that the branch of `key` ended here, and returns the
    /// list it was told to go by then.
    ///
    /// Two changes close together can leave the holder's node with another offer to make, one
    /// interval later. The test waits for that long as well. Whatever the replica's node hears
    /// afterwards then has a reason of its own, and tells something of the save that made it.
    async fn hears_that_the_branch_ended(&mut self, key: &BranchKey) -> Option<u64> {
        let unit = &self.holder.unit;
        let interval = *unit.runtime.inner.state_publication_interval.value();
        let lifecycle = unit
            .runtime
            .branch_lifecycle(&unit.lifecycle_placement())
            .expect("the running holder has a list");
        let branches = lifecycle.catalog();
        let branch = Some(key.clone());
        timeout(WAIT, async {
            while branches.newest(&branch).is_some() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the holder drops the state of a branch it forgot");
        let ended = branches.cursor();
        let list = timeout(WAIT, async {
            loop {
                let word = self.next_word().await;
                if let Some(reached) = word.reached
                    && reached.epoch == ended.epoch
                    && reached.sequence >= ended.sequence
                {
                    return word.list;
                }
            }
        })
        .await
        .expect("the replica's node is told what changed among the holder's branches");
        sleep(interval).await;
        list
    }

    /// Waits until the replica's node is offered a list later than `earlier`, and returns its
    /// revision.
    async fn hears_of_a_list_after(&mut self, earlier: Option<u64>) -> u64 {
        timeout(WAIT, async {
            loop {
                if let Some(list) = self.next_word().await.list
                    && Some(list) > earlier
                {
                    return list;
                }
            }
        })
        .await
        .expect("the replica's node is offered the list the holder saved for a settled forget")
    }

    /// Waits until the holder's node stored a list later than `earlier`, and returns its revision.
    async fn stores_a_list_after(&self, earlier: Option<u64>) -> u64 {
        let unit = &self.holder.unit;
        timeout(WAIT, async {
            loop {
                if let Some(stored) = unit.stored_revision()
                    && Some(stored) > earlier
                {
                    return stored;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the holder's node stores the list that a forget waits for")
    }

    /// The replica's node takes no offers of the holder's branches for now.
    fn replica_takes_no_offers(&self) {
        let unit = &self.holder.unit;
        let lifecycle = unit
            .runtime
            .branch_lifecycle(&unit.lifecycle_placement())
            .expect("the running holder has a list");
        let said = ReadinessSwitch {
            incarnation: REPLICA_RUN,
            counter: 1,
        };
        let replica = named::<ClusterNodeName>(REPLICA);
        lifecycle
            .replication()
            .replica_not_ready(&replica, said, || Some(REPLICA_RUN));
        let replicas = BTreeSet::from([replica]);
        assert!(lifecycle.replication().ready_replicas(&replicas).is_empty());
    }

    /// The replica's node tells the holder's that it takes them again.
    fn replica_takes_offers_again(&self) {
        let unit = &self.holder.unit;
        unit.runtime.handle_state_replica_readiness(
            &named::<ClusterNodeName>(REPLICA),
            StateReplicaReadiness {
                placement: unit.lifecycle_placement().to_remote(),
                readiness: ReplicaReadiness::Ready,
                incarnation: REPLICA_RUN,
                counter: 2,
            },
        );
    }

    /// The replica answers that it stored the holder's list of `revision`.
    fn replica_stored_list(&self, revision: u64) {
        let unit = &self.holder.unit;
        unit.replica_stored(REPLICA, unit.lifecycle_placement(), revision);
    }

    async fn stop(self) {
        self.holder.processor.stop().await;
        self.replica.shutdown(test_teardown_ceiling()).await;
        self.transport.shutdown(test_teardown_ceiling()).await;
    }
}

impl DrivenClaims<'_> {
    /// Has the unit save its list for whatever waits for that, and waits until it is stored.
    async fn save_owed(&mut self) {
        self.store_owed();
        assert!(self.save.runs(), "a claim or a forget waits for a save");
        self.saved().await;
    }

    /// The list that the next offer of the unit's changes names to the unit's replicas, if they may
    /// have one.
    fn offered_list(&self) -> Option<u64> {
        let lifecycle = self
            .unit
            .runtime
            .branch_lifecycle(&self.unit.lifecycle_placement())
            .expect("the unit saved a list");
        Some(lifecycle.changed_branches().lifecycle?.lsm)
    }
}

/// The replicas hear at once that a branch of the holder ended, together with the list to go by. The
/// list without the branch may be ready only after that, and then a replica that has the list
/// before asks for nothing. The forget waits for the replica all the same. So the holder's node
/// makes its next offer once the new list is stored, long before the unit's next regular snapshot.
#[nervix_primitives::test]
async fn a_replica_hears_of_a_removal_whose_list_is_saved_after_the_branch_ended() {
    let mut nodes = ReplicatedHolder::start().await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    assert!(nodes.holder.release(&beta).await.is_ok());
    let before = nodes.holder.unit.stored_revision();

    let (completion, memory) = nodes.holder.hold_save_room();
    let forgotten = nodes.holder.forget(&[&beta]);
    nodes.holder.until_a_save_waits(&memory).await;
    let told = nodes.hears_that_the_branch_ended(&beta).await;
    assert!(
        told <= before,
        "no list without the branch is stored yet, but the replica was told of revision {told:?}"
    );

    drop((completion, memory));
    let removal = nodes.hears_of_a_list_after(before).await;
    assert_eq!(nodes.holder.unit.stored_revision(), Some(removal));
    assert_eq!(nodes.holder.unit.stored(), named_branches(&[&zeta, &gamma]));
    assert!(
        !forgotten.is_finished(),
        "a takeover by the replica would bring the key back"
    );
    assert_eq!(nodes.holder.unit.counts(), holding(2));

    nodes.replica_stored_list(removal);
    assert_eq!(
        answer_of(forgotten).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(nodes.holder.unit.counts(), holding(1));
    nodes.stop().await;
}

/// An older record that waits at the holder goes on once the holder's own node stored a list
/// without the key. So the holder drops the key before the claim settles, and keeps that list from
/// its replicas. None of its branches changes when the claim settles later, so nothing but the
/// list saved then gives the holder's node a reason to tell the replicas that the key is gone.
#[nervix_primitives::test]
async fn a_replica_hears_of_a_removal_that_settles_long_after_the_branch_ended() {
    let mut nodes = ReplicatedHolder::start().await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    let before = nodes.holder.unit.stored_revision();

    let older = nodes
        .holder
        .forget_with_confirmation(&[&beta], PartitionForgetConfirmation::Stored);
    assert_eq!(
        answer_of(older).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    let kept_here = nodes.holder.unit.stored_revision();
    assert!(kept_here > before);
    let told = nodes.hears_that_the_branch_ended(&beta).await;
    assert!(
        told <= before,
        "the claimant's replicas may lack the key, but the holder's was told of revision {told:?}"
    );

    let settlement = nodes.holder.forget(&[&beta]);
    let removal = nodes.hears_of_a_list_after(kept_here).await;
    assert_eq!(nodes.holder.unit.stored(), named_branches(&[&zeta, &gamma]));
    assert!(!settlement.is_finished());
    assert_eq!(nodes.holder.unit.counts(), holding(2));

    nodes.replica_stored_list(removal);
    assert_eq!(
        answer_of(settlement).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(nodes.holder.unit.counts(), holding(1));
    nodes.stop().await;
}

/// A replica can take no offers for a while. The save for a settled forget has nobody to tell then,
/// and the forget waits for as long as the replica does. Once it takes offers again, the holder's
/// node offers it the list which that save stored. The holder saves nothing more for it.
#[nervix_primitives::test]
async fn a_replica_that_took_no_offers_hears_of_a_settled_removal_once_it_takes_them_again() {
    let mut nodes = ReplicatedHolder::start().await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    let before = nodes.holder.unit.stored_revision();

    nodes.replica_takes_no_offers();
    let forgotten = nodes.holder.forget(&[&beta]);
    let removal = nodes.stores_a_list_after(before).await;
    assert_eq!(nodes.holder.unit.stored(), named_branches(&[&zeta, &gamma]));
    assert!(!forgotten.is_finished());
    assert_eq!(nodes.holder.unit.counts(), holding(2));

    nodes.replica_takes_offers_again();
    assert_eq!(nodes.hears_of_a_list_after(before).await, removal);
    nodes.replica_stored_list(removal);
    assert_eq!(
        answer_of(forgotten).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(nodes.holder.unit.stored_revision(), Some(removal));
    assert_eq!(nodes.holder.unit.counts(), holding(1));
    nodes.stop().await;
}

/// One list names every branch, so a settled removal is withheld while another key's claimant may
/// lack a replica that has the key. The replicas are offered both removals once that key's claim
/// has settled too.
#[nervix_primitives::test]
async fn a_withheld_removal_is_offered_once_the_other_keys_claim_settles() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    let restored = [(&beta, 1), (&zeta, 2), (&gamma, 4)];
    let mut holder = DrivenClaims::begin(&unit, unit.restored_branches(&restored).await);

    holder
        .forget_with_confirmation(&beta, PartitionForgetConfirmation::Stored)
        .await;
    holder.save_owed().await;
    assert_eq!(holder.offered_list(), None, "only this node needs the list");

    holder.forget(&zeta).await;
    holder.save_owed().await;
    assert_eq!(unit.stored(), named_branches(&[&gamma]));
    assert_eq!(
        holder.offered_list(),
        None,
        "the list lacks a key whose claimant may have no replica with it"
    );

    holder.forget(&beta).await;
    holder.save_owed().await;
    assert_eq!(holder.offered_list(), Some(holder.instances.version()));
}

/// The save made for a settled removal starts once the one before it has ended. The unit can give up
/// another key until then, whose claimant may lack a replica that has the key, and the same list
/// leaves out both. So the replicas are offered neither until that key's claim has settled too.
#[nervix_primitives::test]
async fn a_settled_removal_is_withheld_with_a_key_given_up_before_its_save_starts() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    let restored = [(&beta, 1), (&zeta, 2), (&gamma, 4)];
    let mut holder = DrivenClaims::begin(&unit, unit.restored_branches(&restored).await);

    holder.forget(&zeta).await;
    holder
        .forget_with_confirmation(&beta, PartitionForgetConfirmation::Stored)
        .await;
    holder.save_owed().await;
    assert_eq!(unit.stored(), named_branches(&[&gamma]));
    assert_eq!(
        holder.offered_list(),
        None,
        "the list lacks a key whose claimant may have no replica with it"
    );

    holder.forget(&beta).await;
    holder.save_owed().await;
    assert_eq!(holder.offered_list(), Some(holder.instances.version()));
}

/// A branch that the holder has outside its partition can end for good, for example because it
/// expired, while a forget waits for its save. The holder looks for such branches only once nothing
/// waits, and no claimant has asked it to forget their keys. So another removal that settles in
/// between does not wait for them, and the replicas are offered the list that leaves out all of
/// these keys.
#[nervix_primitives::test]
async fn a_branch_that_ended_for_good_withholds_no_settled_removal() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let [beta, zeta, upsilon, gamma] = ["beta", "zeta", "upsilon", "gamma"].map(tenant);
    let restored = [(&beta, 1), (&zeta, 2), (&upsilon, 3), (&gamma, 4)];
    let mut holder = DrivenClaims::begin(&unit, unit.restored_branches(&restored).await);

    holder.forget(&beta).await;
    assert!(holder.instances.remove(&Some(zeta)).is_some());
    holder.moves.retain_held(&holder.instances);
    assert_eq!(unit.counts(), holding(3));

    holder.forget(&upsilon).await;
    holder.save_owed().await;
    assert_eq!(unit.stored(), named_branches(&[&gamma]));
    assert_eq!(holder.offered_list(), Some(holder.instances.version()));
    assert_eq!(unit.counts(), holding(2));
    holder.moves.confirm_forgotten(holder.instances.version());
    assert_eq!(unit.counts(), holding(0));
}

/// A settled removal whose own save failed waits for whichever save comes next. Where another
/// forget asks for that one, the replicas are offered the removal with it, although the other
/// forget alone would leave them as they are.
#[nervix_primitives::test]
async fn a_removal_whose_save_failed_is_offered_with_the_save_of_a_later_forget() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let [beta, gamma] = ["beta", "gamma"].map(tenant);
    let restored = unit.restored_branches(&[(&beta, 1), (&gamma, 4)]).await;
    let mut holder = DrivenClaims::begin(&unit, restored);

    holder.forget(&beta).await;
    holder.store_owed();
    // The save ends before it has begun to write, and the unit learns that it failed.
    holder.save = ClaimedLifecycleSave::default();
    let failed = LifecycleSaveEnd::Failed(Report::new(BranchLruSnapshotError::Persist { lsm: 1 }));
    let snapshot_due =
        holder
            .moves
            .lifecycle_saved(&unit.runtime, &unit.domain, Some(failed), &holder.instances);
    assert!(!snapshot_due, "the unit's snapshot comes in its own time");

    // The holder has no branch of this key, so nothing waits for the key's claimant.
    let elsewhere = tenant("lambda");
    holder
        .forget_with_confirmation(&elsewhere, PartitionForgetConfirmation::Stored)
        .await;
    holder.save_owed().await;
    assert_eq!(unit.stored(), named_branches(&[&gamma]));
    assert_eq!(holder.offered_list(), Some(holder.instances.version()));
}
