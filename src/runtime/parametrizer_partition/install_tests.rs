//! Which keys a parametrizer partition has once its owner starts from a registry its node kept.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a partition that starts again in the middle of a change of the partition
//!   count or after one, from a registry of an earlier time or of the present change: which keys it
//!   leaves to the partition that has them, which it goes on with, and that the next registry it
//!   stores names none it left out.
//! - **Depends on.** The production partition owner services and schedule application of one node.
//! - **Must not know.** How a registry comes to the node a partition starts on, or what the units of
//!   a processor or relay do with their own lists.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::{
    CheckpointLineage, ParametrizerPartitionEpoch, ResolvedParametrizerPartitions,
};

use super::super::{
    tests::at,
    transition_tests::{
        TestNode, changed_epoch, direct, first_epoch, inherited, inherited_tenant, moved_tenants,
        scheduled,
    },
    *,
};

/// The partition that starts again.
const RETURNING: Unit = Unit::partition(1);

/// The partition a change of the count brings one of its keys from, or takes one of its keys to.
const OTHER: Unit = Unit::partition(5);

/// The revision of a registry a test leaves a node, which is later than any the partition stored.
const LATER_REVISION: u64 = 100;

/// A tenant whose branch lies in [`RETURNING`] under `to` and lay in `former` under `from`.
fn tenant_from(
    former: Unit,
    from: ResolvedParametrizerPartitions,
    to: ResolvedParametrizerPartitions,
) -> BranchKey {
    moved_tenants(from, former, to, RETURNING)
        .next()
        .assured("some tenant of ten thousand lies in these two partitions")
}

impl TestNode {
    /// Leaves this node a registry of the stopped partition `unit` that was stored in the partition
    /// transition `stored_during`, or outside any. It names each of `branches`, a key with the
    /// lifetime of its branch.
    fn leave_registry(
        &self,
        unit: Unit,
        stored_during: Option<PartitionEpochNumber>,
        branches: &[(&BranchKey, u64)],
    ) {
        let mut entries = Vec::with_capacity(branches.len());
        for (key, incarnation) in branches {
            entries.push(BranchSnapshotEntry {
                key: Some((*key).clone()),
                last_ingestion: at(1),
                incarnation: *incarnation,
            });
        }
        let transition = stored_during.map(StoredTransition::during);
        let payload = encode_branch_lru_snapshot(&entries, transition)
            .assured("a registry of a few branches encodes");
        let registry = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm: LATER_REVISION,
            payload,
        };
        self.runtime
            .persist_branch_lru_snapshot(self.registry_of(unit), registry)
            .assured("the node keeps the registry of a partition it owns");
    }

    /// The keys that the registry this node keeps of partition `unit` names, each with the lifetime
    /// of its branch.
    fn registered(&self, unit: Unit) -> Vec<(Option<BranchKey>, u64)> {
        let registry = self
            .runtime
            .restorable_branch_lru_snapshot(&self.registry_of(unit))
            .assured("the node reads the registry it keeps")
            .assured("the partition stored a registry")
            .stored()
            .assured("the stored registry decodes");
        let mut named = Vec::with_capacity(registry.branches.len());
        for branch in registry.branches {
            named.push((branch.lifetime.key, branch.lifetime.incarnation));
        }
        named
    }

    /// The lifetime of the branch of `key` in partition `unit`, if the partition has one.
    async fn named_lifetime(&self, unit: Unit, key: &BranchKey) -> Option<u64> {
        self.owner(unit, |owner| owner.registry.incarnation_of(key))
            .await
    }
}

/// Two keys whose partition comes back in the middle of a change from eight partitions to four. The
/// change brings `moved` to it from partition 5, and leaves `stayed` where it was.
struct ShrinkingCount {
    node: TestNode,
    epoch: ParametrizerPartitionEpoch,
    moved: BranchKey,
    stayed: BranchKey,
}

impl ShrinkingCount {
    async fn start() -> Self {
        let (from, to) = (direct(8), direct(4));
        let [moved, stayed] = [OTHER, RETURNING].map(|former| tenant_from(former, from, to));
        let node = TestNode::start().await;
        node.apply(&scheduled(&first_epoch(from))).await;
        for key in [&moved, &stayed] {
            node.place(key, at(1))
                .await
                .assured("each partition places a key of its own");
        }
        let epoch = changed_epoch(from, to);
        node.apply(&scheduled(&epoch)).await;
        node.activate().await;
        Self {
            node,
            epoch,
            moved,
            stayed,
        }
    }
}

/// A change of the count can bring a partition a key that it had once and that an earlier change
/// took away. A registry from that time still names the key, although its branch may have ended in
/// the partition that has it now, and another one begun there. So the partition takes the key over
/// with the branch it has today. The keys that stayed go on at once.
#[nervix_primitives::test]
async fn a_registry_from_before_the_change_leaves_out_the_keys_the_change_brings() {
    for stored_during in [None, Some(PartitionEpochNumber::FIRST)] {
        let ShrinkingCount {
            node,
            epoch,
            moved,
            stayed,
        } = ShrinkingCount::start().await;
        let present = node.lifetime_of(OTHER, &moved).await;
        let own = node.lifetime_of(RETURNING, &stayed).await;
        let ended = present
            .checked_add(1)
            .assured("a test's lifetimes are small");
        node.stop_partition(RETURNING).await;
        node.leave_registry(RETURNING, stored_during, &[(&moved, ended), (&stayed, own)]);

        node.start_partitions(&scheduled(&epoch)).await;
        assert_ne!(
            node.named_lifetime(RETURNING, &moved).await,
            Some(ended),
            "the registry is outdated, stored during {stored_during:?}"
        );
        assert_eq!(node.named_lifetime(RETURNING, &stayed).await, Some(own));
        let goes_on = node
            .place(&moved, at(2))
            .await
            .assured("the partition takes the key over from the one that has it");
        assert_eq!(goes_on, present, "stored during {stored_during:?}");
    }
}

/// A registry that a partition stored in the present change names a key of the change only once the
/// partition took it over. The former partition has forgotten the key when this one starts again,
/// so no other registry names its branch.
#[nervix_primitives::test]
async fn a_registry_of_the_present_change_keeps_the_keys_the_partition_took_over() {
    let ShrinkingCount {
        node,
        epoch,
        moved,
        stayed,
    } = ShrinkingCount::start().await;
    let own = node.lifetime_of(RETURNING, &stayed).await;
    let taken_over = node
        .place(&moved, at(2))
        .await
        .assured("the partition takes the key over from the one that has it");
    node.take_keys_over(RETURNING).await;
    assert!(!node.holds(OTHER, &moved).await, "the key has moved");

    node.stop_partition(RETURNING).await;
    node.start_partitions(&scheduled(&epoch)).await;
    assert_eq!(
        node.named_lifetime(RETURNING, &moved).await,
        Some(taken_over)
    );
    assert_eq!(node.named_lifetime(RETURNING, &stayed).await, Some(own));
}

/// Once a change is over no partition looks for its keys in another one. A registry from before it
/// still names the keys that the change took away. Their branches are in the partition the count
/// places them in, whichever change the registry was stored in. The partition stores a registry
/// without them next.
#[nervix_primitives::test]
async fn a_registry_from_before_a_finished_change_leaves_out_the_keys_the_change_took_away() {
    let count = direct(8);
    let gone = moved_tenants(direct(4), RETURNING, count, OTHER)
        .next()
        .assured("some tenant of ten thousand lies in these two partitions");
    let stayed = tenant_from(RETURNING, direct(4), count);
    for stored_during in [None, Some(PartitionEpochNumber::FIRST)] {
        let node = TestNode::start().await;
        let schedule = scheduled(&first_epoch(count));
        node.apply(&schedule).await;
        node.stop_partition(RETURNING).await;
        node.leave_registry(RETURNING, stored_during, &[(&gone, 3), (&stayed, 4)]);

        node.start_partitions(&schedule).await;
        assert_eq!(node.named_lifetime(RETURNING, &gone).await, None);
        assert_eq!(node.named_lifetime(RETURNING, &stayed).await, Some(4));

        node.stop_partition(RETURNING).await;
        assert_eq!(node.registered(RETURNING), [(Some(stayed.clone()), 4)]);
    }
}

/// Where an external producer places the keys, no count tells which partition has one. So the
/// partition goes on with every key its registry names, in a change and outside one, and has no new
/// registry to store for that.
#[nervix_primitives::test]
async fn a_registry_of_inherited_partitions_leaves_no_key_out() {
    let grown = changed_epoch(inherited(4), inherited(8));
    for epoch in [first_epoch(inherited(8)), grown] {
        let elsewhere = inherited_tenant("acme", 5, &epoch);
        let node = TestNode::start().await;
        let schedule = scheduled(&epoch);
        node.apply(&schedule).await;
        node.stop_partition(RETURNING).await;
        node.leave_registry(RETURNING, None, &[(&elsewhere, 3)]);

        node.start_partitions(&schedule).await;
        assert_eq!(node.named_lifetime(RETURNING, &elsewhere).await, Some(3));
        let revision = node
            .owner(RETURNING, |owner| owner.registry.version())
            .await;
        assert_eq!(revision, LATER_REVISION, "the registry stays as it is");
    }
}
