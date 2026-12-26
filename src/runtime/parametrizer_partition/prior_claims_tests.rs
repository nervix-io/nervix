//! What a node can say about the keys that a unit's stored lifecycle names in a partition
//! transition.
//!
//! Layer: test harness.
//! - **Owns.** Which branches of a followed table count as ones this node saw come in, what that
//!   and the owner's word say about a prior claim, what ends the wait for that word, and the
//!   owner's complete table as the tests of other modules have it reach a node.
//! - **Depends on.** The production partition service and its questions on one node, and a
//!   partition's owner on another that answers only when a test has it do so.
//! - **Must not know.** What a unit does with a copy of a key it cannot have claimed, or how an
//!   owner finds out what a node missed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_models::{ParametrizerPartitionEpoch, ResolvedParametrizerPartitions};
use nervix_primitives::{sync::Notify, time::timeout};
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    parametrizer_partition::{
        TestBranchPartition,
        follower_tests::HANG_GUARD,
        test_table_view,
        tests::tenant,
        transition_tests::{changed_epoch, direct},
    },
    test_fixtures::{
        SilentOwner, domain, install_unpaced_test_domain, named,
        scheduled_domains::scheduled_repartitioning, test_event_relays, test_execution_revision,
    },
};

/// The unit whose claims these tests ask about. The change from four partitions to eight brings it
/// keys that partition 1 had until then.
const CLAIMANT: Unit = Unit::partition(5);

/// The lifetime a key keeps in whichever partition has it.
const LIFETIME: u64 = 4;

impl TestBranchPartition {
    /// The owner brings this node its complete table, which holds `branches` at `version`, as it
    /// does when this node missed something. It answers whatever was asked before that.
    pub(in crate::runtime) async fn receive_complete_table(
        &self,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let table = test_table_view(self.service.scheduled_owner.clone(), version, branches);
        self.receive_table(&table).await;
    }

    /// The same while the branch that `key` has in `incarnation` is leaving the partition, which has
    /// no other one.
    pub(in crate::runtime) async fn receive_table_of_a_leaving_branch(
        &self,
        version: u64,
        key: &BranchKey,
        incarnation: u64,
    ) {
        let leaving = BranchTableEntryWire {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            draining: true,
        };
        let table = BranchTableView::replace_from_wire(
            tenant_order(),
            self.service.scheduled_owner.clone(),
            version,
            vec![leaving],
        )
        .assured("the key of a test branch is valid");
        self.receive_table(&table).await;
    }

    async fn receive_table(&self, table: &BranchTableView) {
        let arrives = Notify::new();
        arrives.notify_one();
        self.receive_table_once(table, &arrives).await;
    }

    /// The same for `table`, whose pages the node has begun to fetch and which `arrives` completes.
    async fn receive_table_once(&self, table: &BranchTableView, arrives: &Notify) {
        let owner = self.service.scheduled_owner.clone();
        let news = BranchPublicationRequest::ReplaceTable {
            subject: self.service.subject.clone(),
            version: table.version,
        };
        let held = self
            .service
            .take_news(&owner, &news, |_version| async {
                arrives.notified().await;
                Ok(table.clone())
            })
            .await
            .assured("a follower takes the table of the partition's scheduled owner");
        assert_eq!(held.version, Some(table.version));
    }

    /// Waits until this node asked the owner about its table and has yet to get the answer.
    #[cfg(feature = "shuttle")]
    pub(in crate::runtime) async fn until_asked(&self) {
        self.service.confirmation.until_unanswered().await;
    }

    /// Waits until the owner answered every question this node has asked about its table.
    pub(in crate::runtime) async fn until_answered(&self) {
        let confirmation = &self.service.confirmation;
        let last = confirmation
            .next_question()
            .checked_sub(1)
            .assured("questions are numbered from one");
        timeout(HANG_GUARD, confirmation.until_confirmed(last))
            .await
            .expect("the partition's owner answers");
    }
}

/// A node on which the claimant restores its branches, and which follows the claimant's partition.
struct ClaimantsNode {
    runtime: Runtime,
    owner: SilentOwner,
    partition: TestBranchPartition,
    transition: UnitPartitionTransition,
}

impl ClaimantsNode {
    /// The node, before any table of the partition has reached it.
    async fn new() -> Self {
        let runtime = Runtime::default();
        install_unpaced_test_domain(&runtime, &domain("default"));
        let owner = SilentOwner::beside(&runtime).await;
        let transition = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST,
            current: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                nonzero!(8u16),
            )),
            previous: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                nonzero!(4u16),
            )),
            holding: Default::default(),
            unit: CLAIMANT,
        };
        let partition = runtime.install_test_branch_partition_of_epoch(
            &domain("default"),
            &transition.parametrizer,
            transition.unit,
            transition.epoch,
            owner.node.clone(),
        );
        Self {
            runtime,
            owner,
            partition,
            transition,
        }
    }

    /// The node, whose list of the partition names `listed` in [`LIFETIME`].
    async fn listing(listed: &[&str]) -> Self {
        let node = Self::new().await;
        let mut branches = Vec::new();
        for name in listed {
            branches.push((tenant(name), LIFETIME));
        }
        node.partition.replace(1, branches);
        node
    }

    /// What the unit goes by as it begins to read its lifecycle.
    fn begin_reading(&self) -> TableBeforeRead {
        self.runtime
            .table_of_claims(&domain("default"), &self.transition)
            .assured("this node knows the table of the claimant's partition")
    }

    /// The same once it has read its lifecycle, while nothing else happened.
    fn read_lifecycle(&self) -> TableAtRead {
        self.begin_reading().lifecycle_read()
    }

    /// The owner's word that this node's table is its own. It answers whatever was asked before.
    fn owner_confirms(&self) {
        let confirmation = &self.partition.service.confirmation;
        confirmation.owner_answered(confirmation.begin_question());
    }

    /// Whether this node saw the branch of tenant `name` come into the table.
    fn witnessed(&self, name: &str) -> Option<bool> {
        let entry = self.partition.service.view.load().entry(&tenant(name))?;
        Some(entry.witnessed)
    }
}

/// A plan in which `owner` owns the claimant's partition in the epoch `number`.
fn plan_with_the_partition_on(owner: &str, number: PartitionEpochNumber) -> Arc<ExecutionRevision> {
    let epoch = ParametrizerPartitionEpoch {
        number,
        ..changed_epoch(direct(4), direct(8))
    };
    let plan = scheduled_repartitioning(&domain("default"), &epoch, owner, []);
    ExecutionRevision::from_scheduled(&plan).assured("the fixture schedules a complete revision")
}

/// What the unit's node says about a claim of tenant `name` in [`LIFETIME`].
fn prior_claim(at_read: &TableAtRead, name: &str) -> PriorClaim {
    at_read.evidence().prior_claim(&tenant(name), LIFETIME)
}

/// A node sees a branch come in with a change of the table it follows, and with a table it reads
/// itself, unless the node missed that change. The owner knows whether it did. Its complete table
/// says so, and no branch in that counts as seen, however the table relates to the one before.
#[nervix_primitives::test]
async fn a_branch_counts_as_seen_until_the_owner_sends_its_complete_table() {
    let node = ClaimantsNode::listing(&["acme"]).await;
    assert_eq!(
        node.witnessed("acme"),
        Some(false),
        "the node followed no table before"
    );

    let create = BranchDecisionKind::Create;
    node.partition
        .publish(2, [(tenant("beta"), LIFETIME, create)]);
    node.partition
        .publish(3, [(tenant("beta"), LIFETIME, BranchDecisionKind::Keep)]);
    let mut branches = Vec::new();
    for name in ["acme", "beta", "gamma"] {
        branches.push((tenant(name), LIFETIME));
    }
    node.partition.replace(7, branches.clone());
    assert_eq!(node.witnessed("acme"), Some(false));
    assert_eq!(node.witnessed("beta"), Some(true));
    assert_eq!(node.witnessed("gamma"), Some(true));

    let mut present = branches.clone();
    present.push((tenant("delta"), LIFETIME));
    for version in [7, 5] {
        node.partition
            .receive_complete_table(version, present.clone())
            .await;
        for name in ["acme", "beta", "gamma", "delta"] {
            assert_eq!(
                node.witnessed(name),
                Some(false),
                "an owner that restarted can send a table of revision {version} after revision 7"
            );
        }
    }

    node.partition.replace(8, [(tenant("acme"), 9)]);
    assert_eq!(
        node.witnessed("acme"),
        Some(true),
        "the node knew another lifetime of the key"
    );
}

/// The unit can have claimed only a key whose lifetime its partition had by then, and the partition
/// tells this node of a lifetime before the unit gets any input of the key. So the list of the
/// moment the unit read its lifecycle settles each key it names. A lifetime that came in later was
/// not claimed, once the owner said that the node had missed nothing.
#[nervix_primitives::test]
async fn a_lifetime_the_node_saw_come_in_later_was_not_claimed_before() {
    let node = ClaimantsNode::listing(&["acme"]).await;
    let at_read = node.read_lifecycle();
    node.partition
        .publish(2, [(tenant("beta"), LIFETIME, BranchDecisionKind::Create)]);
    assert_eq!(prior_claim(&at_read, "acme"), PriorClaim::Possible);
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Unanswered);
    assert_eq!(prior_claim(&at_read, "gamma"), PriorClaim::Unanswered);
    let mut answered = pin!(at_read.until_answered());
    assert!(answered.as_mut().now_or_never().is_none());

    node.owner_confirms();
    timeout(HANG_GUARD, answered)
        .await
        .expect("the owner's word ends the wait");
    assert_eq!(prior_claim(&at_read, "acme"), PriorClaim::Possible);
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Excluded);
    assert_eq!(prior_claim(&at_read, "gamma"), PriorClaim::Excluded);
}

/// Reading a lifecycle takes a while when it names many branches, and the partition can take a key
/// over meanwhile. That key's copy is outdated as well.
#[nervix_primitives::test]
async fn a_lifetime_that_comes_in_as_the_lifecycle_is_read_was_not_claimed_before() {
    let node = ClaimantsNode::listing(&[]).await;
    let reading = node.begin_reading();
    node.partition
        .publish(2, [(tenant("beta"), LIFETIME, BranchDecisionKind::Create)]);
    let at_read = reading.lifecycle_read();

    node.owner_confirms();
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Excluded);
}

/// The owner sends its complete table to a node that missed something. What the node missed may be
/// the very lifetime the unit claimed before it stopped.
#[nervix_primitives::test]
async fn a_lifetime_that_came_with_the_complete_table_may_have_been_claimed_before() {
    let node = ClaimantsNode::listing(&["acme"]).await;
    let at_read = node.read_lifecycle();
    node.partition
        .receive_complete_table(9, [(tenant("beta"), LIFETIME)])
        .await;

    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Possible);
    assert_eq!(prior_claim(&at_read, "acme"), PriorClaim::Possible);
    assert_eq!(
        at_read.evidence().prior_claim(&tenant("beta"), 3),
        PriorClaim::Excluded,
        "the partition has another lifetime of the key"
    );
    assert_eq!(prior_claim(&at_read, "gamma"), PriorClaim::Excluded);
}

/// The owner may have sent a complete table before the unit read its lifecycle, and the partition
/// can have gone on since. Only what the owner says after that answers the unit.
#[nervix_primitives::test]
async fn a_complete_table_on_its_way_as_the_lifecycle_is_read_answers_nothing() {
    let node = ClaimantsNode::listing(&[]).await;
    let arrives = Notify::new();
    let table = test_table_view(node.owner.node.clone(), 9, [(tenant("beta"), LIFETIME)]);
    let mut receiving = pin!(node.partition.receive_table_once(&table, &arrives));
    assert!(receiving.as_mut().now_or_never().is_none());

    let at_read = node.read_lifecycle();
    arrives.notify_one();
    receiving.await;
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Unanswered);

    node.owner_confirms();
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Possible);
}

/// A node reads the table itself for a branch it lacks. That table is the owner's, and does not say
/// whether the branch is new or the node missed it. The owner's word does.
#[nervix_primitives::test]
async fn a_table_the_node_read_itself_leaves_the_question_open() {
    let node = ClaimantsNode::listing(&[]).await;
    let at_read = node.read_lifecycle();
    node.partition.replace(2, [(tenant("beta"), LIFETIME)]);
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Unanswered);

    node.owner_confirms();
    assert_eq!(
        prior_claim(&at_read, "beta"),
        PriorClaim::Excluded,
        "the node had missed nothing, so the branch began as the node followed the table"
    );
}

/// A node that decides the partition cannot have missed any of its decisions.
#[nervix_primitives::test]
async fn a_node_that_decides_the_partition_knows_at_once() {
    let node = ClaimantsNode::new().await;
    let _decided = node.runtime.install_test_owned_branch_partition_of_epoch(
        &domain("default"),
        &node.transition.parametrizer,
        node.transition.unit,
        node.transition.epoch,
        named("node-1"),
    );
    let at_read = node.read_lifecycle();
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Excluded);
}

/// A node that just installed the partition has nothing to compare a lifecycle with.
#[nervix_primitives::test]
async fn a_node_without_a_table_can_say_nothing() {
    let node = ClaimantsNode::new().await;
    let at_read = node
        .runtime
        .table_of_claims(&domain("default"), &node.transition);
    assert!(at_read.is_none());
}

/// Once the owner's node is gone nobody can give its word, and the plan that names the next owner
/// may itself wait for the unit. Without that word the list may only be behind.
#[nervix_primitives::test]
async fn nobody_waits_for_the_word_of_an_owner_that_left() {
    let node = ClaimantsNode::listing(&["acme"]).await;
    let at_read = node.read_lifecycle();
    let mut answered = pin!(at_read.until_answered());
    assert!(answered.as_mut().now_or_never().is_none());

    node.owner.leave();
    timeout(HANG_GUARD, answered)
        .await
        .expect("the owner's departure ends the wait");
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Possible);
}

/// A plan that gives the partition another owner installs it anew here, and waits for the unit to
/// hand its branches over after that. The unit hands none over before it restored them.
#[nervix_primitives::test]
async fn nobody_waits_for_the_word_of_an_owner_the_node_no_longer_follows() {
    let node = ClaimantsNode::listing(&["acme"]).await;
    let at_read = node.read_lifecycle();
    let mut answered = pin!(at_read.until_answered());
    assert!(answered.as_mut().now_or_never().is_none());

    // Another plan that leaves the partition as it is ends nothing.
    node.runtime.announce_installed_revision(&domain("default"));
    assert!(answered.as_mut().now_or_never().is_none());

    let subject = node.partition.service.subject.clone();
    let next = ParametrizerPartitionService::new(
        subject.clone(),
        None,
        named("node-3"),
        RelayPartitioning::Whole,
        tenant_order(),
        2,
        Default::default(),
        node.runtime
            .parametrizer_branch_changes(&subject.domain, &subject.parametrizer),
    );
    node.runtime.install_partition_service(&next);
    timeout(HANG_GUARD, answered)
        .await
        .expect("the partition's next service ends the wait");
    assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Possible);
}

/// A plan that installs the partition anew can have to wait for the unit before it installs
/// anything, and the unit hands no branch over before it restored them all. So the owner's word is
/// not worth waiting for from the moment the plan begins. A plan that fails leaves the partition as
/// it is, and then the word counts again.
#[nervix_primitives::test]
async fn nobody_waits_for_the_word_of_an_owner_a_plan_is_about_to_replace() {
    let node = ClaimantsNode::listing(&["acme"]).await;
    let at_read = node.read_lifecycle();
    let epoch = node.transition.epoch;

    let unchanged = plan_with_the_partition_on("node-2", epoch);
    let begun = node.runtime.abandon_tables_replaced_by(&unchanged);
    assert!(at_read.until_answered().now_or_never().is_none());
    assert_eq!(
        prior_claim(&at_read, "beta"),
        PriorClaim::Unanswered,
        "the plan leaves the partition as it is"
    );
    drop(begun);

    let without_it = test_execution_revision(&domain("default"), test_event_relays(&["orders"]));
    for plan in [
        plan_with_the_partition_on("node-3", epoch),
        plan_with_the_partition_on("node-2", epoch.next()),
        without_it,
    ] {
        let mut answered = pin!(at_read.until_answered());
        assert!(answered.as_mut().now_or_never().is_none());
        let begun = node.runtime.abandon_tables_replaced_by(&plan);
        timeout(HANG_GUARD, answered)
            .await
            .expect("a plan that replaces the partition ends the wait as it begins");
        assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Possible);

        drop(begun);
        assert_eq!(prior_claim(&at_read, "beta"), PriorClaim::Unanswered);
    }
}
