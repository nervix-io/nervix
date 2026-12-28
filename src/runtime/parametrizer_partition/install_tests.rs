//! Which keys a parametrizer partition has once its owner starts from a registry its node kept, and
//! which revision its next registry gets.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a partition that starts again in the middle of a change of the partition
//!   count or after one, from a registry of an earlier time or of the present change: which keys it
//!   leaves to the partition that has them, which it goes on with, and that the next registry it
//!   stores names none it left out. Also that a registry gets a new revision whenever it says
//!   something else, as it does when its partition enters or leaves a change.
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
        TestNode, by_tenant, changed_epoch, direct, first_epoch, inherited, inherited_tenant,
        moved_tenants, scheduled,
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
                wasm: nervix_models::BranchWasmStates::none(),
                claimed_in: None,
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

    /// The registry of partition `unit` as its owner would store it now.
    async fn present_registry(&self, unit: Unit) -> PersistedRuntimeStateEntry {
        self.owner(unit, |owner| owner.registry_checkpoint())
            .await
            .assured("a registry of a few branches encodes")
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
/// partition goes on with every key its registry names, in a change and outside one, whenever it
/// stored the registry.
#[nervix_primitives::test]
async fn a_registry_of_inherited_partitions_leaves_no_key_out() {
    let grown = changed_epoch(inherited(4), inherited(8));
    for (epoch, stored_during) in [
        (first_epoch(inherited(8)), None),
        (grown.clone(), None),
        (grown.clone(), Some(grown.number)),
    ] {
        let elsewhere = inherited_tenant("acme", 5, &epoch);
        let node = TestNode::start().await;
        let schedule = scheduled(&epoch);
        node.apply(&schedule).await;
        node.stop_partition(RETURNING).await;
        node.leave_registry(RETURNING, stored_during, &[(&elsewhere, 3)]);

        node.start_partitions(&schedule).await;
        assert_eq!(node.named_lifetime(RETURNING, &elsewhere).await, Some(3));
    }
}

/// A registry names the change of the count that its partition took part in as it stored it. So a
/// partition that starts from one of another time says something else from then on, although it goes
/// on with the same branches. Its registry then gets the next revision, because a replica takes no
/// second copy of a revision it has. A partition that goes on where it was has nothing to store.
#[nervix_primitives::test]
async fn a_partition_gives_the_registry_of_another_change_its_next_revision() {
    for (from, to) in [(direct(4), direct(8)), (inherited(4), inherited(8))] {
        let change = changed_epoch(from, to);
        let key = if to.is_inherited() {
            inherited_tenant("acme", 1, &change)
        } else {
            tenant_from(RETURNING, from, to)
        };
        for (epoch, present) in [
            (change.clone(), Some(change.number)),
            (change.retired(), None),
        ] {
            for stored_during in [None, Some(PartitionEpochNumber::FIRST), Some(change.number)] {
                let node = TestNode::start().await;
                let schedule = scheduled(&epoch);
                node.apply(&schedule).await;
                node.stop_partition(RETURNING).await;
                node.leave_registry(RETURNING, stored_during, &[(&key, 3)]);

                node.start_partitions(&schedule).await;
                let registry = node.present_registry(RETURNING).await;
                let next = LATER_REVISION
                    .checked_add(1)
                    .assured("a test's revisions are small");
                let expected = if stored_during == present {
                    LATER_REVISION
                } else {
                    next
                };
                assert_eq!(
                    registry.lsm, expected,
                    "stored during {stored_during:?}, started during {present:?}"
                );
                assert_eq!(node.named_lifetime(RETURNING, &key).await, Some(3));
            }
        }
    }
}

/// A partition that no record reaches still takes part in a change of the count, and its registry
/// names the change. So the registry gets a revision of its own as the change begins and as it ends.
/// A schedule that is applied again changes nothing, and the registry stays as it is.
#[nervix_primitives::test]
async fn a_quiet_partitions_registry_gets_a_new_revision_as_a_change_begins_and_as_it_ends() {
    for (from, to) in [(direct(4), direct(8)), (inherited(4), inherited(8))] {
        let before = first_epoch(from);
        let key = if to.is_inherited() {
            inherited_tenant("acme", 1, &before)
        } else {
            tenant_from(RETURNING, from, to)
        };
        let moving = scheduled(&changed_epoch(from, to));
        let node = TestNode::start().await;
        node.apply(&scheduled(&before)).await;
        node.place(&key, at(1))
            .await
            .assured("the partition places a key of its own");

        let mut last = node.present_registry(RETURNING).await;
        for schedule in [
            &moving,
            &moving.with_partition_transition_retired(&by_tenant()),
        ] {
            node.apply(schedule).await;
            let registry = node.present_registry(RETURNING).await;
            assert_ne!(registry.payload, last.payload, "it names another change");
            assert!(
                registry.lsm > last.lsm,
                "{} after {}",
                registry.lsm,
                last.lsm
            );

            node.apply(schedule).await;
            assert_eq!(node.present_registry(RETURNING).await, registry);
            last = registry;
        }
    }
}
