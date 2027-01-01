//! What a node knows of a branch whose rows, or a part of it, reached it before the table that
//! names the branch, and of one that several tables on the node name.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the one count such a branch has on a node: when the partition's owner is
//!   asked, when rows go on without a count, which table takes the count over and which one ends
//!   the branch. That covers a change of the partition count, a partition's next epoch and a
//!   schedule that is taken back.
//! - **Depends on.** Installed partition services, the domain's plan and a loopback cluster whose
//!   partition owner answers only when a test has it answer.
//! - **Must not know.** How rows travel between nodes, or what a processor does with them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU16;

use futures_util::FutureExt as _;
use nervix_models::ResolvedParametrizerPartitions;
use nonzero_ext::nonzero;

use super::{
    BranchDecisionKind::{Create, Drain, Release, Remove},
    tests::{at, clock_at, ordered, tenant},
    *,
};
use crate::runtime::test_fixtures::{
    SilentOwner, attach_loopback_cluster, domain, named, schedule_parametrizer,
};

pub(super) fn by_tenant() -> ParametrizerName {
    named("by_tenant")
}

pub(super) fn node(name: &str) -> ClusterNodeName {
    named(name)
}

fn second_epoch() -> PartitionEpochNumber {
    PartitionEpochNumber::new(nonzero!(2u64))
}

/// The partition `unit` of the test parametrizer in `epoch`.
fn partition(unit: Unit, epoch: PartitionEpochNumber) -> BranchPartitionSubject {
    BranchPartitionSubject {
        domain: domain("default"),
        parametrizer: by_tenant(),
        unit,
        epoch,
    }
}

/// What a schedule says about one partition of which this node keeps a view.
pub(super) struct ScheduledPartition {
    subject: BranchPartitionSubject,
    scheduled_owner: ClusterNodeName,
    /// The owner's state, when this node is the scheduled owner.
    owner: Option<ParametrizerPartition>,
    partitioning: RelayPartitioning,
    transition: Option<UnitPartitionTransition>,
}

impl ScheduledPartition {
    /// The only partition of the test parametrizer in `epoch`, owned by another node.
    pub(super) fn followed(epoch: PartitionEpochNumber, scheduled_owner: ClusterNodeName) -> Self {
        Self {
            subject: partition(Unit::SINGLE, epoch),
            scheduled_owner,
            owner: None,
            partitioning: RelayPartitioning::Whole,
            transition: None,
        }
    }

    /// Installs the partition's view on this node in place of the one it has, as the node does when
    /// it applies the schedule: the view of an earlier epoch goes on beside the new one.
    pub(super) fn install(self, runtime: &Runtime) -> Arc<ParametrizerPartitionService> {
        let key = partition_key(&self.subject);
        let replaced = runtime.inner.parametrizer_partitions.get(&key);
        if let Some(earlier) = &replaced
            && earlier.subject != self.subject
        {
            runtime
                .inner
                .previous_parametrizer_partitions
                .insert((key.clone(), earlier.subject.epoch), earlier.clone());
        }
        let former = runtime.views_before(&self.subject, self.transition.as_ref());
        let parametrizer_changes =
            runtime.parametrizer_branch_changes(&self.subject.domain, &self.subject.parametrizer);
        let service = ParametrizerPartitionService::new(
            self.subject,
            self.owner,
            self.scheduled_owner,
            tenant_order(),
            runtime.next_branch_place_request(),
            clock_at(at(0)),
            ServiceOrigin {
                partitioning: self.partitioning,
                transition: self.transition,
                replaced: replaced.as_deref(),
                former,
                freeze: OwnershipHandoffFreezeState::of_unit(runtime, key),
                parametrizer_changes,
            },
        );
        runtime.install_partition_service(&service);
        service
    }
}

/// The scheduled owner's whole table at `version`, holding `branches`, reaches the view of
/// `service`. Returns whether this node still goes by that view.
pub(super) fn hear_table(
    runtime: &Runtime,
    service: &ParametrizerPartitionService,
    version: u64,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> bool {
    hear_table_of(runtime, service, test_table_start(), version, branches)
}

/// The same for the table of an owner that began with `start`.
pub(super) fn hear_table_of(
    runtime: &Runtime,
    service: &ParametrizerPartitionService,
    start: BranchTableStart,
    version: u64,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> bool {
    let owner = service.scheduled_owner.clone();
    let followed =
        test_fixtures::owners_test_table(owner, version, branches).of_owner_begun_with(start);
    let heard = service.view.load().heard;
    let question = service.confirmation.begin_question();
    let former = runtime.former_views(service);
    let read = service.follow_own_reading(heard, question, followed, &former);
    read == OwnReading::Followed
}

/// The scheduled owner's next decision, about `key`'s branch of `incarnation`, reaches the view of
/// `service`. Returns whether the view took it.
pub(super) fn hear(
    runtime: &Runtime,
    service: &ParametrizerPartitionService,
    key: &BranchKey,
    incarnation: u64,
    kind: BranchDecisionKind,
) -> bool {
    let follows = service.view.load().version;
    let next = follows
        .checked_add(1)
        .expect("the test tables have small versions");
    let publication = BranchTablePublication {
        subject: service.subject.clone(),
        follows,
        version: next.max(incarnation),
        changes: vec![BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind,
            wasm: BranchWasmStates::none(),
        }],
    };
    service.publish(&publication, &runtime.former_views(service))
}

/// The count that the view of `service` has for `key`'s branch of `incarnation`.
pub(super) fn count_in(
    service: &ParametrizerPartitionService,
    key: &BranchKey,
    incarnation: u64,
) -> BranchWork {
    let view = service.view.load();
    let count = view
        .work(key, incarnation)
        .expect("the view knows the branch");
    count.clone()
}

/// Asserts that the view of `service` counts `key`'s branch of `incarnation` in `count`.
pub(super) fn assert_counts_in(
    service: &ParametrizerPartitionService,
    key: &BranchKey,
    incarnation: u64,
    count: &BranchWork,
) {
    assert!(
        count_in(service, key, incarnation).is(count),
        "a branch has one count on a node, whichever of its tables names it"
    );
}

/// The count for rows of `key`'s branch of `incarnation` that another node sent to the partition
/// `unit` of the test parametrizer.
async fn received(
    runtime: &Runtime,
    unit: Unit,
    key: &BranchKey,
    incarnation: u64,
) -> Option<BranchWork> {
    runtime
        .received_branch_work(&domain("default"), &by_tenant(), unit, key, incarnation)
        .await
}

/// The count for a part of `key`'s branch of `incarnation` that this node restores.
pub(super) fn restored(runtime: &Runtime, key: &BranchKey, incarnation: u64) -> BranchWork {
    runtime
        .branch_work_of_part(&domain("default"), &by_tenant(), key, incarnation)
        .expect("a partition is installed for the part's key")
}

/// Rows of a branch can come before the decision that creates it, or after the one that removes
/// it. The owner's table is read when this node's own one does not say which, and a branch that the
/// owner does not name is over. Rows can also name a partition this node does not have, by a
/// partition count it has left already or has yet to install. Its plan says whom to ask then.
#[nervix_primitives::test]
async fn rows_of_an_unknown_branch_go_by_the_table_the_owner_answers_with() {
    let runtime = Runtime::default();
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain("default"));
    let partition = runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    owner.answer_with(8, [(tenant("acme"), 8)]);

    let count = received(&runtime, Unit::partition(1), &tenant("acme"), 8)
        .await
        .expect("the owner's table names the branch");
    owner.until_asked().await;
    assert!(count.is_held());
    assert_counts_in(&partition.service, &tenant("acme"), 8, &count);
    assert!(
        received(&runtime, Unit::SINGLE, &tenant("gamma"), 9)
            .await
            .is_none(),
        "the owner's table does not name the branch, so it is over"
    );
}

/// This node's table can have come as far as a branch and not name it any more, or name a later one
/// of the same key. The branch is over then. Its rows go on without a count, and no question to the
/// owner holds up the rows behind them.
#[nervix_primitives::test]
async fn rows_of_a_branch_that_is_over_ask_nobody() {
    let runtime = Runtime::default();
    let owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain("default"));
    let partition = runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    partition.replace(5, [(tenant("acme"), 4)]);

    for (name, incarnation) in [("gamma", 3), ("acme", 2)] {
        let found = received(&runtime, Unit::SINGLE, &tenant(name), incarnation).now_or_never();
        let Some(count) = found else {
            panic!("the rows of {name} wait for an owner who has nothing to tell them");
        };
        assert!(count.is_none(), "no branch counts the rows of an ended one");
    }
}

/// A teardown takes the domain's plan from the node before it ends the domain's tasks, and nobody
/// knows then whom to ask. Rows that still arrive go on at once.
#[nervix_primitives::test]
async fn rows_of_a_domain_without_a_plan_ask_nobody() {
    let runtime = Runtime::default();
    let owner = SilentOwner::beside(&runtime).await;
    let partition = runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        owner.node.clone(),
        [(tenant("acme"), 1)],
    );

    let unknown = received(&runtime, Unit::SINGLE, &tenant("gamma"), 9).now_or_never();
    assert!(
        matches!(unknown, Some(None)),
        "rows of a branch that the table does not name go on without a count, found {unknown:?}"
    );
    let count = received(&runtime, Unit::SINGLE, &tenant("acme"), 1)
        .now_or_never()
        .flatten()
        .expect("rows of a branch that the table names are counted");
    assert_counts_in(&partition.service, &tenant("acme"), 1, &count);
}

/// This node can become the owner of a partition while it waits for the one before to answer. The
/// rows go by its own table then, which holds every branch there is.
#[nervix_primitives::test]
async fn rows_that_wait_for_an_owner_go_by_the_table_of_the_next_one() {
    let runtime = Runtime::default();
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain("default"));
    runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    let waiting = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        async move { received(&runtime, Unit::SINGLE, &tenant("gamma"), 9).await }
    });
    owner.until_asked().await;

    runtime.install_test_owned_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        node("node-1"),
    );
    owner.leave();
    let count = waiting.await.expect("nobody stops the rows");
    assert!(count.is_none(), "the owner's own table lacks the branch");
}

/// While a partition's owner is out of reach, this node's table can lack a branch that lives: a
/// later one of a key it names, one that is newer than the table, or one with a number that an owner
/// gave a second time after it started again. Rows of such a branch are counted beside what the
/// table says, and that stays as it was. The table that names the branch at last takes the same
/// count over.
#[nervix_primitives::test]
async fn rows_count_ahead_of_the_table_of_an_owner_that_is_out_of_reach() {
    let runtime = Runtime::default();
    let owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain("default"));
    let partition = runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    partition.replace(5, [(tenant("acme"), 4)]);
    owner.leave();

    let ahead = [("acme", 9), ("gamma", 8), ("delta", 3)];
    let mut counts = Vec::new();
    for (name, incarnation) in ahead {
        let count = received(&runtime, Unit::SINGLE, &tenant(name), incarnation)
            .await
            .expect("rows of a branch that may live are counted");
        assert!(count.is_living(), "nothing says that the branch is over");
        assert!(!count.is_held(), "no table has named the branch yet");
        counts.push(count);
        let named_here = runtime
            .followed_branch_incarnation(&domain("default"), &by_tenant(), &tenant("acme"))
            .expect("this node holds the owner's table");
        assert_eq!(
            named_here,
            Some(4),
            "rows that arrive do not change what the table says about their key"
        );
    }
    assert!(
        received(&runtime, Unit::SINGLE, &tenant("acme"), 2)
            .await
            .is_none(),
        "the table names a later branch of the key, so this one is over"
    );

    partition.replace(
        10,
        ahead.map(|(name, incarnation)| (tenant(name), incarnation)),
    );
    for ((name, incarnation), count) in ahead.into_iter().zip(&counts) {
        assert_counts_in(&partition.service, &tenant(name), incarnation, count);
        assert!(count.is_held(), "the table names the branch now");
    }
}

/// A table that is older than a branch says nothing about it, whatever the branch has counted here
/// already. Once the partition's table has come as far as the branch, it names the branch and takes
/// the count over, or the branch is over.
#[test]
fn a_branch_counted_ahead_waits_for_a_table_that_has_come_as_far() {
    let runtime = Runtime::default();
    let partition = runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        node("node-2"),
        [(tenant("acme"), 1)],
    );
    let gamma = partition.count_ahead(&tenant("gamma"), 9);
    let delta = partition.count_ahead(&tenant("delta"), 8);

    partition.replace(5, [(tenant("acme"), 1)]);
    for count in [&gamma, &delta] {
        assert!(count.is_living(), "an older table ends no later branch");
    }
    partition.publish(6, [(tenant("gamma"), 6, Create)]);
    assert!(
        gamma.is_living(),
        "an earlier branch of the key does not end the later one"
    );

    partition.replace(9, [(tenant("acme"), 1), (tenant("gamma"), 9)]);
    assert_counts_in(&partition.service, &tenant("gamma"), 9, &gamma);
    assert!(gamma.is_held(), "the table names the branch now");
    assert!(
        delta.is_removed(),
        "a table that has come as far as the branch and does not name it ends it"
    );
}

/// This node can restore a part of a branch before it hears of the branch. The part starts like any
/// other, and the decision that creates the branch finds its count. A part of a branch that the
/// table has passed starts nothing.
#[test]
fn a_part_restored_ahead_of_the_table_starts_unless_the_table_has_passed_its_branch() {
    let runtime = Runtime::default();
    let partition = runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        node("node-2"),
        [(tenant("acme"), 1)],
    );
    let part = restored(&runtime, &tenant("gamma"), 9);
    assert!(part.is_living(), "the branch is newer than the table");

    partition.publish(9, [(tenant("gamma"), 9, Create)]);
    assert_counts_in(&partition.service, &tenant("gamma"), 9, &part);
    assert!(
        restored(&runtime, &tenant("delta"), 3).is_removed(),
        "a branch that the table has passed without naming it is over"
    );
}

/// An owner that started again goes on from the last table it saved, so it can give a number a second
/// time. A node that was out of reach holds a table that has passed such a branch, and brings a part
/// of it back before the owner's present table arrives. The part starts nothing by itself, and rows
/// that name the branch go on without a count. The present table finds the part's count: the branch
/// it names goes on like any other, and one that it does not name either is over for good.
#[nervix_primitives::test]
async fn a_part_of_a_branch_that_an_outdated_table_has_passed_goes_on_by_the_present_one() {
    let runtime = Runtime::default();
    schedule_parametrizer(&runtime, &domain("default"));
    let partition = runtime.install_test_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        node("node-2"),
        [],
    );
    let service = &partition.service;
    partition.replace(7, [(tenant("acme"), 1)]);
    let gamma = restored(&runtime, &tenant("gamma"), 4);
    let delta = restored(&runtime, &tenant("delta"), 5);
    for (name, incarnation, part) in [("gamma", 4, &gamma), ("delta", 5, &delta)] {
        assert!(part.is_removed(), "the table has passed the branch");
        let rows = received(&runtime, Unit::SINGLE, &tenant(name), incarnation).now_or_never();
        assert!(
            matches!(rows, Some(None)),
            "rows of a branch that is over go on without a count, found {rows:?}"
        );
    }
    drop(restored(&runtime, &tenant("epsilon"), 3));
    let read = runtime
        .branch_work_for_readers(
            &domain("default"),
            &by_tenant(),
            Unit::SINGLE,
            &tenant("epsilon"),
            3,
        )
        .expect("a session hears of the end of the branch whose rows it reads");
    assert!(
        read.is_removed(),
        "a session waits for no branch that is over, though the view still counts for its part"
    );

    let present = || async {
        Ok(test_fixtures::owners_test_table(
            node("node-2"),
            6,
            [(tenant("acme"), 1), (tenant("gamma"), 4)],
        ))
    };
    let told = service
        .install_table(|| runtime.former_views(service), present)
        .await
        .expect("the owner's table is at hand");
    assert_eq!(
        told.version,
        Some(6),
        "the owner's word replaces a later table"
    );
    assert_counts_in(service, &tenant("gamma"), 4, &gamma);
    assert!(gamma.is_living(), "the branch lives, and so does its part");
    assert!(delta.is_removed(), "no table names the branch");
    assert!(
        service.view.load().work(&tenant("delta"), 5).is_none(),
        "the view keeps no count of a branch that is over"
    );
}

/// Keys divided among `count` partitions by their fingerprint.
fn direct(count: NonZeroU16) -> RelayPartitioning {
    RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(count))
}

/// The partition `unit` of the test parametrizer while its partition count grows from two to three.
fn growing_partition(unit: Unit, scheduled_owner: ClusterNodeName) -> ScheduledPartition {
    let [previous, current] = [nonzero!(2u16), nonzero!(3u16)].map(direct);
    ScheduledPartition {
        subject: partition(unit, second_epoch()),
        scheduled_owner,
        owner: None,
        partitioning: current,
        transition: Some(UnitPartitionTransition {
            parametrizer: by_tenant(),
            epoch: second_epoch(),
            current,
            previous,
            holding: BTreeSet::new(),
            unit,
        }),
    }
}

/// A node that keeps a view of every partition while the partition count grows from two to three.
/// No table has reached any of the views yet.
pub(super) struct GrowingCount {
    pub(super) runtime: Runtime,
    /// A key that lies in the first of two partitions, and has its place in the last of three.
    pub(super) moving: BranchKey,
    /// The partition the key lies in.
    pub(super) holder: Arc<ParametrizerPartitionService>,
    /// The partition that takes the key over.
    pub(super) claimant: Arc<ParametrizerPartitionService>,
}

impl GrowingCount {
    const HOLDER: Unit = Unit::partition(0);
    const CLAIMANT: Unit = Unit::partition(2);

    pub(super) fn start() -> Self {
        let runtime = Runtime::default();
        let holder = growing_partition(Self::HOLDER, node("node-2")).install(&runtime);
        growing_partition(Unit::partition(1), node("node-2")).install(&runtime);
        let claimant = growing_partition(Self::CLAIMANT, node("node-2")).install(&runtime);
        let lies_in = |unit: Unit, count: NonZeroU16, key: &BranchKey| {
            let holder = direct(count).unit_of(&Some(key.clone()));
            holder.expect("every key has its partition") == unit
        };
        let moving = (0..1_000)
            .map(|index| tenant(&format!("tenant-{index}")))
            .find(|key| {
                lies_in(Self::HOLDER, nonzero!(2u16), key)
                    && lies_in(Self::CLAIMANT, nonzero!(3u16), key)
            })
            .expect("one of a thousand tenants moves from the first partition to the new one");
        Self {
            runtime,
            moving,
            holder,
            claimant,
        }
    }
}

/// While the partition count changes, a restored part counts in the partition that takes its key
/// over, although the key still lies in another one. The table of the partition it lies in finds
/// that count, so the branch keeps one count throughout the move. A table of the partition that
/// takes the key over says nothing about the branch before it names it, however far it has come: the
/// two partitions number their branches apart.
#[test]
fn a_branch_keeps_its_count_while_its_key_moves_to_another_partition() {
    let growing = GrowingCount::start();
    let GrowingCount {
        runtime,
        moving,
        holder,
        claimant,
    } = &growing;
    let part = restored(runtime, moving, 7);

    assert!(hear_table(runtime, holder, 40, [(moving.clone(), 7)]));
    assert_counts_in(holder, moving, 7, &part);
    assert!(hear_table(runtime, claimant, 50, [(tenant("acme"), 3)]));
    assert!(part.is_living(), "the key is yet to come to this partition");

    assert!(hear(runtime, holder, moving, 7, Release));
    assert!(part.is_living(), "a branch goes on while its key moves");
    assert!(hear(runtime, claimant, moving, 7, Create));
    assert_counts_in(claimant, moving, 7, &part);
    assert!(hear(runtime, holder, moving, 7, Remove));
    assert!(part.is_living(), "the partition that has the key decides");
    assert!(hear(runtime, claimant, moving, 7, Remove));
    assert!(part.is_removed());
}

/// A node can miss the steps of a move and get whole tables instead. The table of the partition
/// that gives a key away then names the branch beside that of the one that takes the key over. It
/// can name it again later too, when its owner starts again from an older copy. The branch goes on
/// for as long as one table says so. It drains once none does, and ends with the last one that
/// names it.
#[test]
fn a_branch_that_two_tables_name_ends_with_the_last_of_them() {
    let growing = GrowingCount::start();
    let GrowingCount {
        runtime,
        moving,
        holder,
        claimant,
    } = &growing;
    let part = restored(runtime, moving, 7);

    assert!(hear_table(runtime, holder, 40, [(moving.clone(), 7)]));
    assert!(hear_table(runtime, claimant, 50, [(moving.clone(), 7)]));
    assert!(hear(runtime, holder, moving, 7, Remove));
    assert!(
        part.is_living(),
        "the partition that gave the key away does not end the branch"
    );

    assert!(hear_table(runtime, holder, 45, [(moving.clone(), 7)]));
    assert!(hear(runtime, claimant, moving, 7, Drain));
    assert!(part.is_living(), "one table still says that it lives");
    assert!(hear(runtime, holder, moving, 7, Remove));
    assert!(!part.is_living(), "the last table that names it drains it");
    assert!(!part.is_removed());

    assert!(hear(runtime, claimant, moving, 7, Remove));
    assert!(part.is_removed());
}

/// A node can have given back the table of the partition that a key leaves, because the owner there
/// does not count it among its followers. What that table said last about the branch holds up nobody:
/// the partition that has the key now drains and ends it.
#[test]
fn a_table_that_was_given_back_holds_up_no_drain_of_another_partition() {
    let growing = GrowingCount::start();
    let GrowingCount {
        runtime,
        moving,
        holder,
        claimant,
    } = &growing;
    let part = restored(runtime, moving, 7);
    assert!(hear_table(runtime, holder, 40, [(moving.clone(), 7)]));
    let answered = holder.work_of_living(&[], &runtime.former_views(holder));
    assert_eq!(answered, Some(Vec::new()));
    assert!(
        part.is_living(),
        "what the table said stands while nobody knows better"
    );

    assert!(hear_table(runtime, claimant, 50, [(moving.clone(), 7)]));
    assert!(hear(runtime, claimant, moving, 7, Drain));
    assert!(!part.is_living());
}

/// The view on the owner's own node can count a branch beside the owner's table, such as one whose
/// key is yet to come to the partition. Another node that reads the table is told how many branches
/// it gets, and those are the ones of the table, or it could never put the table together.
#[nervix_primitives::test]
async fn an_owner_answers_with_the_branches_of_its_table_alone() {
    let GrowingCount {
        runtime, moving, ..
    } = GrowingCount::start();
    let local = node("node-1");
    attach_loopback_cluster(&runtime, &local).await;
    let mut claimant = growing_partition(GrowingCount::CLAIMANT, local);
    let mut owner = ParametrizerPartition::new(
        claimant.subject.clone(),
        Some(nonzero!(8usize)),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    owner.place(ordered(&tenant("acme")), at(1));
    claimant.owner = Some(owner);
    let subject = claimant.subject.clone();
    let service = claimant.install(&runtime);
    let part = restored(&runtime, &moving, 7);
    assert_counts_in(&service, &moving, 7, &part);

    let request = BranchTablePageRequest {
        subject,
        version: None,
        offset: 0,
    };
    let answer = runtime
        .answer_branch_table_page(&request)
        .expect("the owner answers with its table");
    let BranchOwnershipAnswer::Table { total, entries, .. } = answer else {
        panic!("a question for the table is answered with it, found {answer:?}");
    };
    let mut named_keys = Vec::new();
    for entry in entries {
        named_keys.push(BranchKey::from_remote_key(entry.key).expect("the table's keys are valid"));
    }
    assert_eq!(named_keys, [Some(tenant("acme"))]);
    assert_eq!(total, 1, "the owner says how many branches it names");
}

/// A node prepares a partition's next epoch beside the current one, which goes on deciding until
/// the whole cluster has activated the next. The next epoch's owner began with a copy of the
/// registry, so its table can lack a branch that was created since. Such a branch lives until the
/// epoch that names it is retired. One that both epochs name goes on in the next.
#[nervix_primitives::test]
async fn a_branch_only_the_earlier_epoch_names_lives_until_that_epoch_is_retired() {
    let runtime = Runtime::default();
    let [both, only_before] = [tenant("acme"), tenant("gamma")];
    let current =
        ScheduledPartition::followed(PartitionEpochNumber::FIRST, node("node-2")).install(&runtime);
    let branches = [(both.clone(), 1), (only_before.clone(), 9)];
    assert!(hear_table(&runtime, &current, 9, branches));
    let kept = count_in(&current, &both, 1);
    let ending = count_in(&current, &only_before, 9);

    let next = ScheduledPartition::followed(second_epoch(), node("node-2")).install(&runtime);
    assert!(hear_table(&runtime, &next, 8, [(both.clone(), 1)]));
    assert!(
        ending.is_living(),
        "an epoch that the cluster is yet to activate ends no branch of the current one"
    );
    let rows = received(&runtime, Unit::SINGLE, &only_before, 9)
        .await
        .expect("the current epoch still names the branch of these rows");
    assert!(rows.is(&ending));

    runtime.retire_previous_parametrizer_partitions(None).await;
    assert!(ending.is_removed(), "no table names the branch any more");
    assert!(kept.is_living());
    assert!(hear(&runtime, &next, &both, 1, Drain));
    assert!(!kept.is_living(), "the next epoch decides about the branch");
    assert!(hear(&runtime, &next, &both, 1, Remove));
    assert!(kept.is_removed());
}

/// While a node holds two epochs of a partition, rows whose branch no table has named yet count in
/// the view of the next one. If the current epoch's owner created the branch, its decision finds
/// that count.
#[test]
fn an_earlier_epoch_finds_a_branch_that_was_counted_in_the_next_ones_view() {
    let runtime = Runtime::default();
    let gamma = tenant("gamma");
    let current =
        ScheduledPartition::followed(PartitionEpochNumber::FIRST, node("node-2")).install(&runtime);
    assert!(hear_table(&runtime, &current, 8, []));
    let next = ScheduledPartition::followed(second_epoch(), node("node-2")).install(&runtime);
    let count = next
        .count_ahead(&gamma, 9, &runtime.former_views(&next))
        .expect("the node goes by the view of the next epoch");

    assert!(hear(&runtime, &current, &gamma, 9, Create));
    assert_counts_in(&current, &gamma, 9, &count);
}

/// A node that fails to apply a schedule goes back to the views it had before. Their branches go on
/// as those views know them, also one that a view took over from another before its own table
/// arrived. A branch that only the withdrawn view knew is over.
#[nervix_primitives::test]
async fn a_withdrawn_schedule_gives_the_branches_back_to_the_views_before_it() {
    let runtime = Runtime::default();
    let install = |owner: &str| {
        ScheduledPartition::followed(PartitionEpochNumber::FIRST, node(owner)).install(&runtime)
    };
    let first = install("node-2");
    assert!(hear_table(&runtime, &first, 1, [(tenant("acme"), 1)]));
    let acme = count_in(&first, &tenant("acme"), 1);
    // No table reaches this one, so what the first one said about the branch stands.
    let second = install("node-3");
    let before = runtime.snapshot_parametrizer_partition_services(&domain("default"));

    let withdrawn = install("node-4");
    let gamma = withdrawn
        .count_ahead(&tenant("gamma"), 2, &FormerViews::default())
        .expect("the node goes by the view it installed last");
    let branches = [(tenant("acme"), 1), (tenant("gamma"), 2)];
    assert!(hear_table(&runtime, &withdrawn, 2, branches));
    runtime
        .restore_parametrizer_partition_services(&domain("default"), before)
        .await;

    assert!(acme.is_living());
    assert!(gamma.is_removed(), "only the withdrawn view knew it");
    assert!(
        !hear_table(&runtime, &withdrawn, 3, [(tenant("gamma"), 2)]),
        "the node does not go by the withdrawn view any more"
    );
    assert!(gamma.is_removed());
    assert!(hear_table(&runtime, &second, 4, []));
    assert!(
        acme.is_removed(),
        "the table that the restored view waited for decides about its branches"
    );
}

/// Another owner has a partition now, and this node replaced its view. What the owner before still
/// sends changes nothing: neither its decisions, nor its whole table, nor rows that would count in
/// the view before.
#[nervix_primitives::test]
async fn a_view_that_was_replaced_takes_nothing_in() {
    let runtime = Runtime::default();
    let install = |owner: &str| {
        ScheduledPartition::followed(PartitionEpochNumber::FIRST, node(owner)).install(&runtime)
    };
    let replaced = install("node-2");
    assert!(hear_table(&runtime, &replaced, 1, [(tenant("acme"), 1)]));
    let acme = count_in(&replaced, &tenant("acme"), 1);
    let next = install("node-3");

    let gamma = tenant("gamma");
    assert!(!hear(&runtime, &replaced, &gamma, 2, Create));
    assert!(!hear_table(&runtime, &replaced, 3, [(gamma.clone(), 2)]));
    let late = || async {
        Ok(test_fixtures::owners_test_table(
            node("node-2"),
            3,
            [(tenant("gamma"), 2)],
        ))
    };
    let held = replaced
        .install_table(FormerViews::default, late)
        .await
        .expect("the owner before gets an answer");
    assert_eq!(held.version, Some(1), "the view keeps the table it had");
    assert!(
        replaced
            .count_ahead(&gamma, 2, &FormerViews::default())
            .is_none(),
        "no table would ever find a count in this view"
    );

    assert!(
        acme.is_living(),
        "what the table before said stands until the next owner's table arrives"
    );
    assert!(hear_table(&runtime, &next, 5, []));
    assert!(acme.is_removed());
}

/// A node can install another view of a partition between the owner's answer and the moment the view
/// takes it in. Whoever asked has learned nothing then, and asks again.
#[nervix_primitives::test]
async fn an_answer_that_no_view_takes_in_is_none() {
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &node("node-1")).await;
    let partition = runtime.install_test_owned_branch_partition(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        node("node-1"),
    );
    runtime
        .refresh_partition_view(&partition.service)
        .await
        .expect("the node goes by this view");

    partition.service.give_up();
    let refusal = runtime
        .refresh_partition_view(&partition.service)
        .await
        .expect_err("the node does not go by this view any more");
    assert!(matches!(
        refusal.current_context(),
        BranchOwnershipError::Unavailable
    ));
}
