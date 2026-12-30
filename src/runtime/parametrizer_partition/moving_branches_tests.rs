//! What a node's views together say about a branch that can move.
//!
//! Layer: test harness.
//! - **Owns.** When a branch counts as held, as gone and as unknown while the partition count
//!   changes: on a node that heard every step of a move, and on one that was out of reach for some.
//!   Whom that node asks, what ends its doubt, and who waits there while one of its units takes over
//!   a branch whose move it missed.
//! - **Depends on.** The schedule a node applies, the look across its views, and the owner of two
//!   partitions on another node, whose news and answers a test gives.
//! - **Must not know.** How a partition takes a key over from another, or what a unit does with the
//!   answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, pin::pin};

use nervix_models::{ParametrizerPartitionEpoch, ResolvedParametrizerPartitions, ScheduledDomain};
use nervix_primitives::time::timeout;
use nonzero_ext::nonzero;

use super::{
    super::{
        follower_tests::by_tenant,
        tests::{at, subject, tenant},
        transition_tests::{
            HANG_GUARD, KeyToMove, TestNode, changed_epoch, direct, inherited, inherited_tenant,
            let_others_wait, lifetimes_after, moved_tenants, scheduled, with_partition_on,
        },
    },
    *,
};
use crate::runtime::{
    branch_listing::{ListConfirmation, ListedLifetime, UnitBranchLists},
    test_fixtures::{SilentOwner, domain, named, unpaced_domain_state},
};

/// The lifetime the key's branch keeps in whichever partition has it.
const LIFETIME: u64 = 7;

/// The lifetime of a branch that the former partition begins for the key after it gave the first
/// one away.
const LATER_LIFETIME: u64 = 8;

impl TestBranchPartition {
    /// From now on this node, which runs `runtime`, follows the partition through `transition`.
    pub(in crate::runtime) fn enter_transition(
        &self,
        runtime: &Runtime,
        transition: &UnitPartitionTransition,
    ) {
        let mut own_part = transition.clone();
        own_part.unit = self.service.subject.unit;
        runtime.note_departures(&self.service, own_part, None);
    }

    /// Same as [`Self::enter_transition`] for a service replacing `former` of the same partition
    /// during `transition` (for example after an owner failover).
    pub(in crate::runtime) fn enter_transition_replacing(
        &self,
        runtime: &Runtime,
        transition: &UnitPartitionTransition,
        former: &Self,
    ) {
        let mut own_part = transition.clone();
        own_part.unit = self.service.subject.unit;
        runtime.note_departures(&self.service, own_part, Some(&former.service));
    }

    /// The change that the partition took part in is over on this node.
    pub(in crate::runtime) fn leave_transition(&self) {
        self.service.leave_transition();
    }
}

#[cfg(not(any(feature = "shuttle", feature = "turmoil", feature = "loom")))]
impl BranchTableView {
    /// This table on a node that heard in `transition` that the branches of `left` left the
    /// partition, and not where they went.
    pub(in crate::runtime) fn noting_that_left(
        mut self,
        transition: &UnitPartitionTransition,
        left: impl IntoIterator<Item = (BranchKey, u64)>,
    ) -> Self {
        let order = self.branches.order().clone();
        let mut departures = Departures::begin(Arc::new(transition.clone()), order);
        for (key, incarnation) in left {
            let key = departures.departed.ordered(key);
            let key = key.assured("a branch that left has the fields of the ones that stayed");
            departures.note(key, incarnation);
        }
        self.departures = Some(departures);
        self
    }
}

/// A change of the partition count, and two of the partitions it moves a key between.
#[derive(Debug, Clone, Copy)]
struct CountChange {
    from: ResolvedParametrizerPartitions,
    to: ResolvedParametrizerPartitions,
    /// The partition that has the key before the count changes.
    former: Unit,
    /// The partition that the change gives the key to.
    next: Unit,
}

impl CountChange {
    /// Both ways a parametrizer gets its partitions, going from four to eight.
    fn growths() -> [Self; 2] {
        [direct, inherited].map(|partitions| Self {
            from: partitions(4),
            to: partitions(8),
            former: Unit::partition(1),
            next: Unit::partition(5),
        })
    }

    /// The same, going from eight to four. The next partition is the first one here that a node
    /// asks about.
    fn shrinks() -> [Self; 2] {
        [direct, inherited].map(|partitions| Self {
            from: partitions(8),
            to: partitions(4),
            former: Unit::partition(5),
            next: Unit::partition(1),
        })
    }

    fn all() -> impl Iterator<Item = Self> {
        Self::growths().into_iter().chain(Self::shrinks())
    }
}

/// A node in a change of the partition count of `by_tenant`. Another node owns both partitions the
/// key can be in.
struct FollowingNode {
    node: TestNode,
    owner: SilentOwner,
    change: CountChange,
    epoch: ParametrizerPartitionEpoch,
    /// A key that moves between the two partitions.
    key: BranchKey,
}

impl FollowingNode {
    /// The node as it begins to run `change`. It has yet to get the tables of the other node.
    async fn begin(change: CountChange) -> Self {
        let CountChange {
            from,
            to,
            former,
            next,
        } = change;
        let runtime = Runtime::default();
        let owner = SilentOwner::beside(&runtime).await;
        runtime.sync_domains(&BTreeMap::from([(
            domain("default"),
            unpaced_domain_state("default"),
        )]));
        let epoch = changed_epoch(from, to);
        let key = if from.is_inherited() {
            inherited_tenant("acme", 1, &epoch)
        } else {
            moved_tenants(from, former, to, next)
                .next()
                .assured("some tenant of ten thousand moves between the two partitions")
        };
        let following = Self {
            node: TestNode { runtime },
            owner,
            change,
            epoch,
            key,
        };
        following.node.apply(&following.schedule()).await;
        following
    }

    /// The node once it knows both tables, of which the former partition's names the key.
    async fn start(change: CountChange) -> Self {
        let following = Self::begin(change).await;
        following.receive(change.former, 1, true).await;
        following.receive(change.next, 1, false).await;
        assert_eq!(following.look(), Some(true));
        following
    }

    /// Another key that the change moves between the same two partitions.
    fn another_key(&self) -> BranchKey {
        let CountChange {
            from,
            to,
            former,
            next,
        } = self.change;
        if from.is_inherited() {
            return inherited_tenant("beta", 1, &self.epoch);
        }
        moved_tenants(from, former, to, next)
            .nth(1)
            .assured("two tenants of ten thousand move between the two partitions")
    }

    /// The change, with both partitions the key can be in on the other node.
    fn schedule(&self) -> ScheduledDomain {
        self.schedule_in(&self.epoch)
    }

    /// The same for the change that begins `epoch`.
    fn schedule_in(&self, epoch: &ParametrizerPartitionEpoch) -> ScheduledDomain {
        let mut moving = scheduled(epoch);
        for unit in [self.change.former, self.change.next] {
            moving = with_partition_on(moving, unit, self.owner.node.clone());
        }
        moving
    }

    /// The owner of partition `unit` brings this node its complete table at `version`, which names
    /// the key's branch or no branch at all.
    async fn receive(&self, unit: Unit, version: u64, names_key: bool) {
        let branches = names_key.then(|| (self.key.clone(), LIFETIME));
        TestBranchPartition {
            service: self.node.service(unit),
        }
        .receive_complete_table(version, branches)
        .await;
    }

    /// The owner of partition `unit` tells this node what it decided about the key's branch next.
    async fn hear(&self, unit: Unit, decision: BranchDecisionKind) {
        self.hear_about(unit, LIFETIME, decision).await;
    }

    /// The owner of partition `unit` tells this node what it decided next about the branch the key
    /// has in `lifetime`.
    async fn hear_about(&self, unit: Unit, lifetime: u64, decision: BranchDecisionKind) {
        let service = self.node.service(unit);
        let follows = service.view.load().version;
        let version = follows
            .checked_add(1)
            .assured("a test decides a handful of times");
        let news = BranchPublicationRequest::Publish(BranchTablePublication {
            subject: service.subject.clone(),
            follows,
            version,
            changes: vec![BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(self.key.clone())),
                incarnation: lifetime,
                kind: decision,
                wasm: BranchWasmStates::none(),
            }],
        });
        let held = self
            .node
            .runtime
            .answer_branch_publication(&service.scheduled_owner, news)
            .await;
        assert_eq!(
            held,
            Ok(HeldBranchTable {
                version: Some(version)
            })
        );
    }

    /// The former partition gives the key away, and its owner tells this node.
    async fn hear_that_the_former_partition_forgot_it(&self) {
        let former = self.change.former;
        self.hear(former, BranchDecisionKind::Release).await;
        assert_eq!(self.look(), Some(true), "a released branch still exists");
        self.hear(former, BranchDecisionKind::Remove).await;
    }

    /// The owner of partition `unit` answers this node's next question about its table, which is at
    /// `version` by then.
    async fn answer(&self, unit: Unit, version: u64, names_key: bool) {
        let service = self.node.service(unit);
        timeout(HANG_GUARD, service.confirmation.until_unanswered())
            .await
            .expect("the partition's owner is asked about its table");
        self.receive(unit, version, names_key).await;
    }

    /// The change, as the unit of the former partition takes part in it.
    fn transition(&self) -> UnitPartitionTransition {
        UnitPartitionTransition {
            parametrizer: by_tenant(),
            epoch: self.epoch.number,
            current: RelayPartitioning::of_partitions(self.change.to),
            previous: RelayPartitioning::of_partitions(self.change.from),
            holding: Default::default(),
            unit: self.change.former,
        }
    }

    /// What this node's views say about the branch the key has in `lifetime`, as a unit in the
    /// change reads them.
    fn look_for(&self, lifetime: u64) -> Option<bool> {
        self.look_for_branch(&self.key, lifetime)
    }

    /// The same for the branch that `key` has in `lifetime`.
    fn look_for_branch(&self, key: &BranchKey, lifetime: u64) -> Option<bool> {
        self.node.runtime.branch_partition_views_hold_incarnation(
            &domain("default"),
            &by_tenant(),
            &self.transition(),
            key,
            lifetime,
        )
    }

    /// What this node's views say about the key's one branch, as a unit in the change reads them.
    fn look(&self) -> Option<bool> {
        let lifetime = self.look_for(LIFETIME);
        let any_lifetime = self.node.runtime.branch_partition_views_hold_key(
            &domain("default"),
            &by_tenant(),
            &self.transition(),
            &self.key,
        );
        assert_eq!(lifetime, any_lifetime, "the key has this one lifetime");
        lifetime
    }

    /// Waits until this node's views say that the branch is gone, as a unit of partition `unit`
    /// does, which looks again only when that partition's view has news.
    async fn until_gone(&self, unit: Unit) {
        let mut changes = self.node.service(unit).changes();
        timeout(HANG_GUARD, async {
            while self.look() != Some(false) {
                changes
                    .changed()
                    .await
                    .assured("the node keeps the partition's service");
            }
        })
        .await
        .expect("the node learns that no partition has the branch");
    }
}

/// The node was out of reach as the next partition took the key over, and hears only that the
/// former one forgot it. No view names the branch then, and yet it goes on. So its state stays
/// until the next partition's owner had its say.
#[nervix_primitives::test]
async fn a_branch_that_left_its_partition_is_unknown_until_the_others_confirm_their_tables() {
    for change in CountChange::all() {
        for unit in [change.former, change.next] {
            let mut following = FollowingNode::start(change).await;
            following.hear_that_the_former_partition_forgot_it().await;
            assert_eq!(
                following.look(),
                None,
                "a partition whose news this node missed can have the branch"
            );
            following.owner.until_asked_about_its_table().await;
            let_others_wait().await;
            assert_eq!(following.look(), None, "nobody has answered yet");

            following.owner.confirm_table();
            following.until_gone(unit).await;
        }
    }
}

/// The next partition's owner sends its complete table once this node is back in its reach. That
/// names the branch, so nothing is unknown any more.
#[nervix_primitives::test]
async fn a_branch_is_found_as_soon_as_its_next_partitions_table_arrives() {
    for change in CountChange::all() {
        let following = FollowingNode::start(change).await;
        following.hear_that_the_former_partition_forgot_it().await;
        assert_eq!(following.look(), None);

        following.receive(change.next, 2, true).await;
        assert_eq!(following.look(), Some(true));
    }
}

/// A node that misses what the former partition decided gets its complete table. That lacks the
/// branch as well, and says no more about where it went.
#[nervix_primitives::test]
async fn a_complete_table_without_the_branch_does_not_say_that_it_ended() {
    for change in CountChange::all() {
        let mut following = FollowingNode::start(change).await;
        following.receive(change.former, 4, false).await;
        assert_eq!(following.look(), None);

        following.owner.until_asked_about_its_table().await;
        following.owner.confirm_table();
        following.until_gone(change.former).await;
    }
}

/// This node is back in reach while the branch leaves its former partition. The complete table says
/// that it is leaving. After that the node hears only that it left, which is no more than it hears of
/// a branch that ended.
#[nervix_primitives::test]
async fn a_branch_that_a_complete_table_calls_leaving_does_not_end_as_it_leaves() {
    for change in CountChange::all() {
        let mut following = FollowingNode::start(change).await;
        TestBranchPartition {
            service: following.node.service(change.former),
        }
        .receive_table_of_a_leaving_branch(4, &following.key, LIFETIME)
        .await;
        assert_eq!(following.look(), Some(true), "it has yet to leave");

        following
            .hear(change.former, BranchDecisionKind::Remove)
            .await;
        assert_eq!(
            following.look(),
            None,
            "the next partition can have the branch"
        );

        following.owner.until_asked_about_its_table().await;
        following.owner.confirm_table();
        following.until_gone(change.former).await;
    }
}

/// While a topic grows, an older record can begin the key anew in the partition that gave its
/// branch away. The branch there says nothing about the one that moved, whether this node heard of
/// each step or gets the complete table after them.
#[nervix_primitives::test]
async fn a_key_begun_anew_in_its_former_partition_does_not_say_that_the_moved_branch_ended() {
    for change in CountChange::all().filter(|change| change.from.is_inherited()) {
        for heard_each_step in [true, false] {
            let mut following = FollowingNode::start(change).await;
            if heard_each_step {
                following.hear_that_the_former_partition_forgot_it().await;
                following
                    .hear_about(change.former, LATER_LIFETIME, BranchDecisionKind::Create)
                    .await;
            } else {
                TestBranchPartition {
                    service: following.node.service(change.former),
                }
                .receive_complete_table(4, [(following.key.clone(), LATER_LIFETIME)])
                .await;
            }
            assert_eq!(following.look_for(LATER_LIFETIME), Some(true));
            assert_eq!(
                following.look_for(LIFETIME),
                None,
                "the next partition can have the first branch"
            );

            following.owner.until_asked_about_its_table().await;
            following.receive(change.next, 2, true).await;
            assert_eq!(following.look_for(LIFETIME), Some(true));
        }
    }
}

/// The former partition names the branch again, in the news of a decision or in a complete table.
/// So the branch has not left it, whatever this node took it for.
#[nervix_primitives::test]
async fn a_view_notes_no_branch_that_its_table_names() {
    for change in CountChange::all() {
        for heard_each_step in [true, false] {
            let following = FollowingNode::start(change).await;
            let may_go_on = || {
                let view = following.node.service(change.former).view.load_full();
                let departures = view.departures.as_ref();
                departures
                    .assured("the partition takes part in the change")
                    .may_go_on(&following.key)
            };
            following.hear_that_the_former_partition_forgot_it().await;
            assert!(may_go_on());

            if heard_each_step {
                following
                    .hear(change.former, BranchDecisionKind::Create)
                    .await;
            } else {
                following.receive(change.former, 4, true).await;
            }
            assert!(!may_go_on());
            assert_eq!(following.look(), Some(true));
        }
    }
}

/// This node asks where the branch went. One owner answers before the branch goes back to its former
/// partition, and the other one after that. Neither table names the branch then, and yet it goes on.
/// So both are asked once more. Only an inherited count lets a branch go back, once the owner of its
/// next partition began again.
#[nervix_primitives::test]
async fn a_branch_that_goes_back_between_two_answers_is_unknown_until_both_owners_answered_again() {
    for change in CountChange::growths() {
        if !change.from.is_inherited() {
            continue;
        }
        let following = FollowingNode::start(change).await;
        following.hear_that_the_former_partition_forgot_it().await;
        assert_eq!(following.look(), None);

        following.answer(change.former, 3, false).await;
        // This node misses that the next partition had the branch and gave it back.
        following.answer(change.next, 4, false).await;
        let_others_wait().await;
        assert_eq!(
            following.look(),
            None,
            "the branch can have moved between the two answers"
        );

        following.answer(change.former, 4, true).await;
        assert_eq!(following.look(), Some(true));
    }
}

/// Another node takes the former partition over, and its table still names the key's branch. This
/// node looks for another branch, which that table lacks, and asks the owners of all partitions one
/// after another, twice. Before the last answer, the key's branch moves as well, on a node that
/// misses who took it over. The answers say where the other branch went, and nothing about this one.
#[nervix_primitives::test]
async fn the_answers_about_one_branch_say_nothing_about_one_that_left_meanwhile() {
    /// A partition that has neither branch at any time. Its owner is asked last.
    const LAST: Unit = Unit::partition(7);

    for change in CountChange::all() {
        let following = FollowingNode::begin(change).await;
        let other = following.another_key();
        let away = with_partition_on(following.schedule(), LAST, named("node-4"));
        following.node.apply(&away).await;
        TestBranchPartition {
            service: following.node.service(change.former),
        }
        .receive_complete_table(
            1,
            [(following.key.clone(), LIFETIME), (other.clone(), LIFETIME)],
        )
        .await;
        following.receive(change.next, 1, false).await;
        following.receive(LAST, 1, false).await;
        let replaced = with_partition_on(away, change.former, named("node-3"));
        following.node.apply(&replaced).await;
        following.receive(change.former, 9, true).await;
        assert_eq!(following.look(), Some(true), "it has yet to move");
        assert_eq!(
            following.look_for_branch(&other, LIFETIME),
            None,
            "it can have moved before the later owner began"
        );

        let all_but_the_last_answer = async || {
            for unit in BTreeSet::from([change.former, change.next]) {
                let version = following.node.service(unit).view.load().version;
                following.answer(unit, version, unit == change.former).await;
            }
        };
        all_but_the_last_answer().await;
        following.answer(LAST, 1, false).await;
        all_but_the_last_answer().await;
        let last = following.node.service(LAST);
        timeout(HANG_GUARD, last.confirmation.until_unanswered())
            .await
            .expect("every partition's owner is asked");
        following.hear_that_the_former_partition_forgot_it().await;
        let mut changes = following.node.service(change.former).changes();
        following.receive(LAST, 1, false).await;
        timeout(HANG_GUARD, async {
            while following.look_for_branch(&other, LIFETIME) != Some(false) {
                changes
                    .changed()
                    .await
                    .assured("the node keeps the partition's service");
            }
        })
        .await
        .expect("the node learns that no partition has the other branch");
        assert_eq!(
            following.look(),
            None,
            "the next partition's owner answered before it took the branch over"
        );

        following.receive(change.next, 2, true).await;
        assert_eq!(following.look(), Some(true));
    }
}

/// Another node takes the former partition over while the count changes, after the key moved. Its
/// table lacks the branch that the table before it named. This node asks both owners then.
#[nervix_primitives::test]
async fn the_table_of_a_partitions_later_owner_does_not_say_that_a_branch_ended() {
    for change in CountChange::all() {
        let following = FollowingNode::start(change).await;
        let replaced = with_partition_on(following.schedule(), change.former, named("node-3"));
        following.node.apply(&replaced).await;
        assert_eq!(
            following.look(),
            None,
            "the later owner's table is not here yet"
        );
        following.receive(change.former, 9, false).await;
        assert_eq!(following.look(), None);

        following.owner.confirm_table();
        let former = following.node.service(change.former);
        for _round in 0..2 {
            timeout(HANG_GUARD, former.confirmation.until_unanswered())
                .await
                .expect("the later owner is asked about its table");
            assert_eq!(following.look(), None, "the later owner has yet to answer");
            // Its complete table answers as well as its word would.
            following.receive(change.former, 9, false).await;
        }
        following.until_gone(change.former).await;
    }
}

/// A plan gives the former partition to another node and then fails, so this node goes back to the
/// service it had before. That one still notes the branch and still finds out where it went.
#[nervix_primitives::test]
async fn a_service_that_a_failed_plan_replaced_still_finds_out_where_a_branch_went() {
    for change in CountChange::all() {
        let mut following = FollowingNode::start(change).await;
        following.hear_that_the_former_partition_forgot_it().await;
        let runtime = &following.node.runtime;
        let before = runtime.snapshot_parametrizer_partition_services(&domain("default"));
        let failing = with_partition_on(following.schedule(), change.former, named("node-3"));
        following.node.apply(&failing).await;
        runtime
            .restore_parametrizer_partition_services(&domain("default"), before)
            .await;
        assert_eq!(following.look(), None);

        following.owner.until_asked_about_its_table().await;
        following.owner.confirm_table();
        following.until_gone(change.former).await;
    }
}

/// This node missed how the change ended and installs the plan of the next one. It replaces one
/// partition after another, and waits at one that is still taking keys over. That partition's unit
/// looks for a branch that left one which was replaced before. It has no reason to look again until
/// there is news, and the plan can still fail. Then the owners are asked after all.
#[nervix_primitives::test]
async fn a_unit_looks_no_more_than_once_while_this_node_waits_to_install_a_later_change() {
    for change in CountChange::growths() {
        let mut following = FollowingNode::start(change).await;
        following.hear_that_the_former_partition_forgot_it().await;
        let runtime = &following.node.runtime;
        let before = runtime.snapshot_parametrizer_partition_services(&domain("default"));
        let later = following.schedule_in(&ParametrizerPartitionEpoch::changed(
            Some(&following.epoch.retired()),
            change.to,
            change.from,
        ));
        let next = following.node.service(change.next);
        let claiming = next.claims.lock().await;
        let mut installing = pin!(following.node.apply(&later));
        let former_is_replaced = async {
            loop {
                nervix_primitives::task::yield_now().await;
                let former = following.node.service(change.former);
                if former.subject.epoch != following.epoch.number {
                    return;
                }
            }
        };
        nervix_primitives::select! {
            biased;
            () = installing.as_mut() => panic!("the installation waits for the claim under way"),
            () = former_is_replaced => {}
        }

        let mut changes = next.changes();
        let mut looks = 0_u32;
        let looking = async {
            loop {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(following.look(), None);
                looks = looks.checked_add(1).assured("the test ends long before");
                changes
                    .changed()
                    .await
                    .assured("the test keeps the partition's service");
            }
        };
        nervix_primitives::select! {
            biased;
            () = installing.as_mut() => panic!("the installation waits for the claim under way"),
            () = looking => {}
            () = let_others_wait() => {}
        }
        assert_eq!(looks, 1, "nothing about the partition changed");

        drop(claiming);
        timeout(HANG_GUARD, installing)
            .await
            .expect("the installation goes on once the claim ended");
        runtime
            .restore_parametrizer_partition_services(&domain("default"), before)
            .await;
        following.owner.until_asked_about_its_table().await;
        following.owner.confirm_table();
        following.until_gone(change.former).await;
    }
}

/// The partitions of a node leave the change before its units do. A unit that still looks by the
/// change then learns nothing from them, rather than that the branch ended.
#[nervix_primitives::test]
async fn partitions_that_left_the_change_do_not_say_that_a_branch_ended() {
    for change in CountChange::all() {
        let following = FollowingNode::start(change).await;
        following.hear_that_the_former_partition_forgot_it().await;
        let retired = following
            .schedule()
            .with_partition_transition_retired(&by_tenant());
        following.node.apply(&retired).await;
        assert_eq!(following.look(), None);
    }
}

/// The end of the change can take a partition out of the plan while this node waits for its owner's
/// answer. The partitions that stay leave the change a moment later. The question ends then, and so
/// does one that began between the two, also on a node that decides about no partition itself.
#[nervix_primitives::test]
async fn the_end_of_the_change_ends_the_question_where_its_branches_are() {
    for change in CountChange::shrinks() {
        let following = FollowingNode::begin(change).await;
        let mut elsewhere = following.schedule();
        let transition = following.transition();
        for unit in transition.units() {
            elsewhere = with_partition_on(elsewhere, unit, following.owner.node.clone());
        }
        let elsewhere = with_partition_on(elsewhere, change.former, named("node-3"));
        following.node.apply(&elsewhere).await;
        following.owner.confirm_table();
        let away = following.node.service(change.former);
        let in_domain = domain("default");
        let runtime = &following.node.runtime;
        let mut asking = pin!(runtime.locate_branches(&in_domain, &transition));
        nervix_primitives::select! {
            biased;
            _ = asking.as_mut() => panic!("the owner of one partition is away"),
            _ = away.confirmation.until_unanswered() => {}
        }

        let mut staying = Vec::new();
        for unit in transition.current.units() {
            staying.push(partition_key(&following.node.service(unit).subject));
        }
        runtime.move_stale_partition_services(&in_domain, &staying);
        let mut asking_later = pin!(runtime.locate_branches(&in_domain, &transition));
        nervix_primitives::select! {
            biased;
            _ = asking.as_mut() => panic!("the partitions that stay are still in the change"),
            _ = asking_later.as_mut() => panic!("a partition of the change has no table here"),
            () = let_others_wait() => {}
        }

        let retired = elsewhere.with_partition_transition_retired(&by_tenant());
        following.node.apply(&retired).await;
        for question in [asking, asking_later] {
            let ended = timeout(HANG_GUARD, question)
                .await
                .expect("no unit here takes a branch for ended by the change any more");
            assert_eq!(ended, ChangeConfirmation::Over);
        }
        assert_eq!(following.look(), None);
    }
}

/// A node that heard the whole move knows at once when the branch ends in its next partition, and
/// asks nobody.
#[nervix_primitives::test]
async fn a_branch_whose_move_was_heard_in_full_is_gone_as_soon_as_it_ends() {
    for change in CountChange::all() {
        let following = FollowingNode::start(change).await;
        following
            .hear(change.next, BranchDecisionKind::Create)
            .await;
        following.hear_that_the_former_partition_forgot_it().await;
        assert_eq!(following.look(), Some(true));

        following
            .hear(change.next, BranchDecisionKind::Remove)
            .await;
        assert_eq!(following.look(), Some(false));
        let_others_wait().await;
        assert!(!following.owner.was_asked_about_its_table());
    }
}

/// The former partition ends a branch it still has, because the branch is idle or has to make room.
/// Nobody took that one over, so it is gone at once.
#[nervix_primitives::test]
async fn a_branch_that_its_former_partition_ended_is_gone_at_once() {
    for change in CountChange::all() {
        let following = FollowingNode::start(change).await;
        following
            .hear(change.former, BranchDecisionKind::Remove)
            .await;
        assert_eq!(following.look(), Some(false));
        let_others_wait().await;
        assert!(!following.owner.was_asked_about_its_table());
    }
}

/// This node was out of reach as the branch began, so none of its views ever named the branch, and
/// a unit goes on with what a copy held of it. The next partition's owner answers the unit before
/// it takes the branch over, and the former one's after it gave the branch away. Neither table
/// names the branch then, and yet it goes on. So both are asked once more.
#[nervix_primitives::test]
async fn a_branch_that_moves_between_two_answers_is_unknown_until_both_owners_answered_again() {
    for change in CountChange::shrinks() {
        let following = FollowingNode::begin(change).await;
        following.receive(change.former, 1, false).await;
        following.receive(change.next, 1, false).await;
        let runtime = &following.node.runtime;
        let transition = following.transition();
        let mut confirmation = ListConfirmation::ask(
            runtime,
            &domain("default"),
            &by_tenant(),
            change.former,
            Some(&transition),
        );
        let says = |confirmation: &ListConfirmation| {
            UnitBranchLists::new(
                runtime,
                &domain("default"),
                &by_tenant(),
                Some(&transition),
                confirmation,
            )
            .find(&Some(following.key.clone()), LIFETIME)
        };

        following.answer(change.next, 1, false).await;
        following.answer(change.former, 3, false).await;
        let_others_wait().await;
        assert_eq!(
            says(&confirmation),
            ListedLifetime::Unknown,
            "the branch can have moved between the two answers"
        );

        let next = following.node.service(change.next);
        let former_answers = async {
            loop {
                nervix_primitives::task::consume_budget().await;
                following.answer(change.former, 3, false).await;
            }
        };
        nervix_primitives::select! {
            biased;
            _ = next.confirmation.until_unanswered() => {}
            () = former_answers => {}
        }
        assert_eq!(says(&confirmation), ListedLifetime::Unknown);

        following.receive(change.next, 2, true).await;
        following.owner.confirm_table();
        timeout(HANG_GUARD, async {
            while !confirmation.is_settled() {
                confirmation.progressed().await;
            }
        })
        .await
        .expect("both owners answer again");
        assert_eq!(says(&confirmation), ListedLifetime::Named);
    }
}

/// What a node heard of a branch before one of its units takes that branch over.
#[derive(Debug, Clone, Copy)]
enum Heard {
    /// The branch began and moved while the node was out of reach.
    Nothing,
    /// Its former partition had it.
    WhereItBegan,
    /// Its former partition gave it away.
    ThatItLeft,
    /// Its next partition has it.
    WhereItWent,
}

/// The next partition's owner takes a branch over and tells this node, before a unit here takes the
/// branch's state. A node that was out of reach may have missed that. While no table here tells of
/// the branch, nobody goes by the tables, for everybody would leave the branch out. One more table of
/// each owner does not change that, since the branch can have moved between the two. Otherwise a read
/// goes on, since it also goes by the former partition's table and by what that notes. So does a
/// statement that changes state, where a key's fingerprint tells its partition. Where external
/// partitions decide, the statement goes by the table of the unit's own partition alone, and waits
/// while that one lacks the branch.
#[nervix_primitives::test]
async fn whoever_would_miss_a_branch_that_a_unit_takes_over_waits_for_the_owners() {
    for change in CountChange::all() {
        for heard in [
            Heard::Nothing,
            Heard::WhereItBegan,
            Heard::ThatItLeft,
            Heard::WhereItWent,
        ] {
            let case = format!("{change:?}, {heard:?}");
            let following = FollowingNode::begin(change).await;
            let knows_former = !matches!(heard, Heard::Nothing);
            following.receive(change.former, 1, knows_former).await;
            following.receive(change.next, 1, false).await;
            match heard {
                Heard::Nothing | Heard::WhereItBegan => {}
                Heard::ThatItLeft => {
                    following.hear_that_the_former_partition_forgot_it().await;
                }
                Heard::WhereItWent => {
                    following
                        .hear(change.next, BranchDecisionKind::Create)
                        .await;
                }
            }

            let runtime = &following.node.runtime;
            let in_domain = domain("default");
            let mut taking = following.transition();
            taking.unit = change.next;
            runtime.expect_taken_branch(&in_domain, &taking, &following.key);

            let lists = |unit| {
                runtime
                    .settled_branch_table(&in_domain, &by_tenant(), unit)
                    .is_ok()
            };
            let changes = |unit| {
                runtime
                    .moving_branch_table_to_change(&in_domain, &taking, unit)
                    .is_some()
            };
            let everybody_misses_it = !knows_former;
            let statement_misses_it = match heard {
                Heard::Nothing => true,
                Heard::WhereItBegan | Heard::ThatItLeft => change.to.is_inherited(),
                Heard::WhereItWent => false,
            };
            for unit in [change.former, change.next] {
                assert_eq!(lists(unit), !everybody_misses_it, "{case}");
            }
            assert_eq!(changes(change.former), !everybody_misses_it, "{case}");
            assert_eq!(changes(change.next), !statement_misses_it, "{case}");

            following.receive(change.former, 5, false).await;
            following.receive(change.next, 5, true).await;
            for unit in [change.former, change.next] {
                assert_eq!(lists(unit), !everybody_misses_it, "{case}");
                assert_eq!(changes(unit), !everybody_misses_it, "{case}");
            }
            assert!(!following.owner.was_asked_about_its_table(), "{case}");

            following.owner.confirm_table();
            for unit in [change.former, change.next] {
                timeout(
                    HANG_GUARD,
                    runtime.until_branch_table_settles(&in_domain, &by_tenant(), unit),
                )
                .await
                .expect("whoever waits has the owners asked")
                .expect("the node keeps its services of both partitions");
                assert!(changes(unit), "{case}");
            }
        }
    }
}

/// The node was out of reach as the branch began and is so again as the branch moves, so no table
/// there ever named it, and a unit of the node takes it over. The next partition's owner answers a
/// page of that unit before it has the branch, and the former one's after it gave the branch away.
/// Neither table tells of the branch then. So the page waits until both answered once more, by when
/// the next partition has it.
#[nervix_primitives::test]
async fn a_page_does_not_leave_out_a_branch_that_moves_between_two_answers() {
    for change in CountChange::shrinks() {
        let following = FollowingNode::begin(change).await;
        following.receive(change.former, 1, false).await;
        following.receive(change.next, 1, false).await;
        let runtime = &following.node.runtime;
        let in_domain = domain("default");
        let mut taking = following.transition();
        taking.unit = change.next;
        runtime.expect_taken_branch(&in_domain, &taking, &following.key);

        let page = async {
            for unit in [change.next, change.former] {
                runtime
                    .until_branch_table_settles(&in_domain, &by_tenant(), unit)
                    .await
                    .expect("the node keeps its services of both partitions");
            }
        };
        let owners = async {
            following.answer(change.next, 1, false).await;
            following.answer(change.former, 3, false).await;
            following.answer(change.next, 2, true).await;
            following.answer(change.former, 3, false).await;
            std::future::pending::<()>().await;
        };
        nervix_primitives::select! {
            biased;
            () = page => {}
            () = owners => {}
        }
        let table = runtime
            .settled_branch_table(&in_domain, &by_tenant(), change.next)
            .expect("the page waited for the table");
        assert!(
            table.entry(&following.key).is_some(),
            "{change:?}: the page leaves the branch out and would look complete"
        );
    }
}

/// A unit takes over a branch that no table on its node tells of, while the owner of a partition is
/// out of reach that no branch of the unit's partition can come from. A page of the unit waits for
/// the owners of its own partition and of the one before, and not for that one. Where external
/// partitions decide where a key belongs, the branch can come from any partition, so there the page
/// waits for all of them.
#[nervix_primitives::test]
async fn a_page_waits_only_for_owners_whose_partitions_its_branches_can_come_from() {
    for change in CountChange::all() {
        let following = FollowingNode::begin(change).await;
        let elsewhere = Unit::partition(2);
        let schedule = with_partition_on(following.schedule(), elsewhere, named("node-3"));
        following.node.apply(&schedule).await;
        following.receive(change.former, 1, false).await;
        following.receive(change.next, 1, false).await;
        let runtime = &following.node.runtime;
        let in_domain = domain("default");
        let mut taking = following.transition();
        taking.unit = change.next;
        runtime.expect_taken_branch(&in_domain, &taking, &following.key);
        following.owner.confirm_table();

        let mut page = pin!(async {
            for unit in [change.former, change.next] {
                runtime
                    .until_branch_table_settles(&in_domain, &by_tenant(), unit)
                    .await
                    .expect("the node keeps its services of both partitions");
            }
        });
        if change.to.is_inherited() {
            let away = following.node.service(elsewhere);
            nervix_primitives::select! {
                biased;
                () = page.as_mut() => panic!("{change:?}: a branch can come from any partition"),
                _ = away.confirmation.until_unanswered() => {}
            }
            continue;
        }
        timeout(HANG_GUARD, page)
            .await
            .expect("the owners of both partitions answer");
    }
}

/// Another node takes the next partition over while a unit here waits for the owners' word on a
/// branch that no table on this node tells of. The service of that partition is a new one then, and
/// the first table it gets tells no more than the one before. So whoever lists the unit's branches
/// goes on waiting.
#[nervix_primitives::test]
async fn a_table_of_a_later_owner_does_not_settle_where_an_unknown_branch_is() {
    for change in CountChange::all() {
        let following = FollowingNode::begin(change).await;
        following.receive(change.former, 1, false).await;
        following.receive(change.next, 1, false).await;
        let runtime = &following.node.runtime;
        let in_domain = domain("default");
        let mut taking = following.transition();
        taking.unit = change.next;
        runtime.expect_taken_branch(&in_domain, &taking, &following.key);

        let replaced = with_partition_on(following.schedule(), change.next, named("node-3"));
        following.node.apply(&replaced).await;
        following.receive(change.next, 9, false).await;
        assert!(
            runtime
                .settled_branch_table(&in_domain, &by_tenant(), change.next)
                .is_err(),
            "{change:?}: the table lacks the branch and would look complete"
        );
    }
}

/// Another node takes a partition over while the count changes, and no unit here has a branch that
/// the tables may lack. Then a page goes by the first table of the new owner, as it does outside a
/// change. It waits for the owner of no other partition.
#[nervix_primitives::test]
async fn a_table_of_a_later_owner_serves_a_page_where_no_branch_is_unknown() {
    for change in CountChange::all() {
        let following = FollowingNode::begin(change).await;
        following.receive(change.former, 1, true).await;
        following.receive(change.next, 1, false).await;
        let runtime = &following.node.runtime;
        let lists = || {
            runtime
                .settled_branch_table(&domain("default"), &by_tenant(), change.next)
                .is_ok()
        };
        assert!(lists(), "{change:?}");

        let replaced = with_partition_on(following.schedule(), change.next, named("node-3"));
        following.node.apply(&replaced).await;
        assert!(
            !lists(),
            "{change:?}: the new owner's table has yet to come"
        );
        following.receive(change.next, 9, false).await;
        assert!(lists(), "{change:?}");
    }
}

/// The count's change ends while this node knows of a branch only that it left its former partition.
/// The notes end with the change, and the next partition's table here lacks the branch. So whoever
/// lists that partition's branches waits for its owner, and for no other one.
#[nervix_primitives::test]
async fn a_branch_that_was_only_noted_is_not_left_out_once_the_change_ends() {
    for change in CountChange::growths() {
        let following = FollowingNode::start(change).await;
        following.hear_that_the_former_partition_forgot_it().await;
        let away = with_partition_on(following.schedule(), change.former, named("node-3"));
        following.node.apply(&away).await;
        let runtime = &following.node.runtime;
        let in_domain = domain("default");
        let parametrizer = by_tenant();
        let lists = |unit| runtime.settled_branch_table(&in_domain, &parametrizer, unit);

        let retired = away.with_partition_transition_retired(&parametrizer);
        following.node.apply(&retired).await;
        assert!(
            lists(change.next).is_err(),
            "{change:?}: the table lacks the branch and would look complete"
        );

        let owners = async {
            following.answer(change.next, 2, true).await;
            std::future::pending::<()>().await;
        };
        nervix_primitives::select! {
            biased;
            table = runtime.until_branch_table_settles(&in_domain, &parametrizer, change.next) => {
                let table = table.expect("the node keeps its service of the partition");
                assert!(table.entry(&following.key).is_some(), "{change:?}");
            }
            () = owners => {}
        }

        let node = NodeRef::new(ModelKind::Parametrizer, ModelName::from(&parametrizer));
        let kept = following.transition().units();
        runtime
            .retire_partition_owner_transitions(&in_domain, &node, &kept)
            .await;
        assert!(
            lists(change.next).is_ok(),
            "{change:?}: a change that is over has no second end"
        );
    }
}

/// The owner of the former partition stays out of reach while a search for a branch waits for it.
/// Then the change ends. The search ends too, although that partition stays: its owner says nothing
/// more about the branches of another one.
#[nervix_primitives::test]
async fn a_search_ends_with_the_change_although_an_owner_stays_away() {
    for change in CountChange::growths() {
        let following = FollowingNode::start(change).await;
        let runtime = &following.node.runtime;
        let in_domain = domain("default");
        let transition = following.transition();
        let former = following.node.service(change.former);
        let mut searching = pin!(runtime.locate_branches(&in_domain, &transition));
        nervix_primitives::select! {
            biased;
            _ = searching.as_mut() => panic!("the owner of both partitions is silent"),
            _ = former.confirmation.until_unanswered() => {}
        }

        let retired = following
            .schedule()
            .with_partition_transition_retired(&by_tenant());
        following.node.apply(&retired).await;
        let ended = timeout(HANG_GUARD, searching)
            .await
            .expect("the change is over, and with it the search");
        assert_eq!(ended, ChangeConfirmation::Over);
    }
}

/// What ends a branch in the partition that had it before the count changed.
#[derive(Debug, Clone, Copy)]
enum Leaving {
    /// The next partition took the branch over, and has this one forget it.
    Forgotten,
    /// The partition has more branches than its share, and this is the least recently active one.
    MakesRoom,
    /// No record of the branch arrived for longer than its lifetime.
    Idle,
}

impl Leaving {
    /// Has `owner` end its branch of `key`. Returns what the nodes that follow the partition hear.
    fn leave(
        self,
        owner: &mut ParametrizerPartition,
        key: &BranchKey,
    ) -> Vec<BranchTablePublication> {
        let told: Vec<_> = match self {
            Self::Forgotten => owner.forget(key).into_iter().collect(),
            Self::MakesRoom => {
                owner.limit = Some(nonzero!(1usize));
                owner.trim_to_limit(None).into_iter().collect()
            }
            Self::Idle => {
                assert!(
                    owner.expire(lifetimes_after(at(1), 2)).is_none(),
                    "a record of the key can still be on its way to the next partition"
                );
                let (draining, removed) = owner.expire_publications(lifetimes_after(at(1), 3));
                draining.into_iter().chain(removed).collect()
            }
        };
        assert!(!owner.registry.contains_key(key), "{self:?}");
        assert!(!told.is_empty(), "a branch left the partition");
        told
    }
}

/// An owner that started again no longer knows which of its branches it gave away. It may have to
/// end such a branch later, for whatever reason. The nodes that follow it do not take the branch for
/// ended then. An owner that was there from the beginning gave away none that it ends for want of
/// room or as idle.
#[nervix_primitives::test]
async fn a_restarted_owner_says_of_a_branch_it_may_have_given_away_that_it_may_go_on() {
    const PARTITION: Unit = Unit::partition(1);
    for leaving in [Leaving::Forgotten, Leaving::MakesRoom, Leaving::Idle] {
        for restarts in [false, true] {
            let ((node, moving), staying) = match leaving {
                Leaving::Forgotten => (
                    KeyToMove::start().await,
                    moved_tenants(direct(4), PARTITION, direct(8), PARTITION)
                        .next()
                        .assured("some tenant of ten thousand stays in the partition"),
                ),
                // Where the count places the keys, one outside its place stays until its next
                // partition has it forgotten. Only an inherited one can be idle, and an owner that
                // started again ends only such a one to make room.
                Leaving::MakesRoom | Leaving::Idle => {
                    let (node, moving) = KeyToMove::start_inherited().await;
                    let staying = inherited_tenant("beta", 1, &moving.epoch);
                    ((node, moving), staying)
                }
            };
            assert_eq!(moving.holder, PARTITION);
            // This key goes on being used, so the first scan for idle ones finds only the other.
            node.place(&staying, lifetimes_after(at(1), 2))
                .await
                .assured("the partition has room for another key");
            if restarts {
                node.save_and_restart_partition(PARTITION).await;
            }

            let service = node.service(PARTITION);
            let following = service.view.load_full();
            let told = node
                .owner(PARTITION, |owner| {
                    let told = leaving.leave(owner, &moving.key);
                    for publication in &told {
                        assert!(service.publish(publication, &FormerViews::default()));
                    }
                    told
                })
                .await;
            let mut followed = BranchTableView::clone(&following);
            let former = FormerViews::default();
            let counts = service.counts(&former);
            for publication in &told {
                followed = followed
                    .apply(publication, &counts)
                    .expect("the owner's decision leads on from the table before it")
                    .view;
            }
            let own = service.view.load_full();
            let may_go_on = match leaving {
                Leaving::Forgotten => true,
                Leaving::MakesRoom | Leaving::Idle => restarts,
            };
            for (view, node) in [(&followed, "a follower"), (&*own, "the owner's own node")] {
                assert!(view.entry(&moving.key).is_none());
                let departures = view
                    .departures
                    .as_ref()
                    .assured("a decision ends no change of the partition count");
                assert_eq!(
                    departures.may_go_on(&moving.key),
                    may_go_on,
                    "{node}, {leaving:?}, restarted: {restarts}"
                );
            }
        }
    }
}

/// While the partition count changes, a key's branch counts as held while any published view
/// of the current or the previous count holds it, as removed once every such view is known and
/// none does, and as unknown while one of those views is missing.
#[nervix_primitives::test]
async fn a_moving_key_is_held_while_any_view_of_either_partition_count_holds_it() {
    let runtime = Runtime::default();
    let subject = subject();
    let owner = ClusterNodeName::parse("node-1").expect("valid owner");
    let partitioning = |count| {
        RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).expect("a positive partition count"),
        ))
    };
    // Growing from two partitions to three: the views of units 0, 1 and 2 decide.
    let transition = UnitPartitionTransition {
        parametrizer: subject.parametrizer.clone(),
        epoch: subject.epoch,
        current: partitioning(3),
        previous: partitioning(2),
        holding: Default::default(),
        unit: Unit::partition(2),
    };
    let holds = |key: &BranchKey| {
        runtime.branch_partition_views_hold_key(
            &subject.domain,
            &subject.parametrizer,
            &transition,
            key,
        )
    };
    let holds_incarnation = |key: &BranchKey, incarnation| {
        runtime.branch_partition_views_hold_incarnation(
            &subject.domain,
            &subject.parametrizer,
            &transition,
            key,
            incarnation,
        )
    };
    let install = |unit, branches: Vec<(BranchKey, u64)>| {
        let partition = runtime.install_test_branch_partition(
            &subject.domain,
            &subject.parametrizer,
            unit,
            owner.clone(),
            branches,
        );
        partition.enter_transition(&runtime, &transition);
        partition
    };
    let first = install(Unit::partition(0), vec![(tenant("acme"), 1)]);
    let _second = install(Unit::partition(1), vec![(tenant("beta"), 2)]);
    assert_eq!(
        holds(&tenant("acme")),
        Some(true),
        "one view holding the key is enough"
    );
    assert_eq!(
        holds(&tenant("gamma")),
        None,
        "while a view is missing, a key no known view holds may still be held"
    );

    let _third = install(Unit::partition(2), Vec::new());
    assert_eq!(holds(&tenant("gamma")), Some(false));
    first.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        holds(&tenant("acme")),
        Some(false),
        "a removed key is held by no view of either count"
    );
    assert_eq!(holds_incarnation(&tenant("beta"), 2), Some(true));
    assert_eq!(
        holds_incarnation(&tenant("beta"), 1),
        Some(false),
        "a view holding another incarnation does not hold this one"
    );
}
