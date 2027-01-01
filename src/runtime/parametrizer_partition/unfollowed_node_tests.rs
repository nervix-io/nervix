//! What a node does that does not follow a partition's owner: it holds a table that nobody keeps up
//! to date, or none, and hears of the partition's branches by the owner's questions and by the word
//! of the nodes that send it rows.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what such a node answers, of the table it gives back, of the records that
//!   wait there, and of the counts by which its sessions hear that a branch ends.
//! - **Depends on.** Installed partition services, the domain's plan and a loopback cluster whose
//!   partition owner answers only when a test has it answer.
//! - **Must not know.** Which nodes an owner asks, or how a session queues and drops rows.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{pin::pin, slice};

use futures_util::poll;
use nervix_interconnect::BranchWorkReport;

use super::{
    BranchDecisionKind::{Drain, Remove},
    counted_ahead_tests::{
        GrowingCount, ScheduledPartition, assert_counts_in, by_tenant, hear, hear_table, node,
        restored,
    },
    test_fixtures::owners_test_table,
    tests::tenant,
    *,
};
use crate::runtime::test_fixtures::{
    SilentOwner, domain, install_unpaced_test_domain, schedule_parametrizer,
};

/// What a node reports of a branch it has nothing of.
const NOTHING: BranchWorkReport = BranchWorkReport {
    draining: false,
    accepted: false,
    generated: false,
    taken: 0,
    finished_at: None,
};

/// What a node reports of a branch while it has the one record in motion that it took of it.
const ONE_RECORD: BranchWorkReport = BranchWorkReport {
    accepted: true,
    taken: 1,
    ..NOTHING
};

/// The branch of tenant `name` with the lifetime `incarnation`.
fn branch(name: &str, incarnation: u64) -> NamedBranch {
    NamedBranch {
        key: tenant(name),
        incarnation,
    }
}

/// A node with a view of the only partition of `by_tenant`, which `node-2` owns. No table of the
/// partition has reached it.
struct UnfollowedNode {
    runtime: Runtime,
    partition: TestBranchPartition,
}

impl UnfollowedNode {
    fn new() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        schedule_parametrizer(&runtime, &domain);
        let partition = runtime.install_test_branch_partition_without_table(
            &domain,
            &by_tenant(),
            Unit::SINGLE,
            node("node-2"),
        );
        Self { runtime, partition }
    }

    /// The owner's question about `branches`, which stand as `standing`, and the node's answer.
    fn ask(
        &self,
        standing: AskedStanding,
        branches: &[NamedBranch],
    ) -> Result<Vec<BranchWorkReport>, RemoteOperationFailure> {
        let service = &self.partition.service;
        let references = branches.iter().map(NamedBranch::reference).collect();
        let answer = self.runtime.answer_branch_work(
            &service.scheduled_owner,
            &service.subject,
            &[],
            standing,
            references,
        )?;
        let BranchOwnershipAnswer::Work { reports } = answer else {
            panic!("a question about work in motion is answered with it, found {answer:?}");
        };
        Ok(reports)
    }

    /// What the node reports of `branches` when the owner asks it.
    fn report(&self, standing: AskedStanding, branches: &[NamedBranch]) -> Vec<BranchWorkReport> {
        self.ask(standing, branches)
            .expect("the node answers the owner of a partition it has a view of")
    }

    /// Input for tenant `name` at an entry point of the node.
    fn take_input(
        &self,
        name: &str,
    ) -> error_stack::Result<Option<BranchHold>, BranchOwnershipError> {
        let domain = domain("default");
        self.runtime
            .count_entrypoint_input(&domain, &by_tenant(), &tenant(name))
    }

    /// Input for tenant `name` at an entry point whose route is ending.
    fn take_last_input(&self, name: &str) -> error_stack::Result<BranchHold, BranchOwnershipError> {
        let domain = domain("default");
        self.runtime
            .count_input_of_ending_route(&domain, &by_tenant(), &tenant(name))
    }

    /// The count by which a session on the node hears that `branch` ends, whose rows another node
    /// sends it.
    fn count_read_rows(&self, branch: &NamedBranch) -> BranchWork {
        let domain = domain("default");
        let NamedBranch { key, incarnation } = branch;
        self.runtime
            .branch_work_for_readers(&domain, &by_tenant(), Unit::SINGLE, key, *incarnation)
            .expect("the node has a view of the partition of these rows")
    }

    /// The node that sent rows of `branch` says that it takes nothing new any more.
    fn hear_of_ending(&self, branch: &NamedBranch) {
        let subject = &self.partition.service.subject;
        let answer = self
            .runtime
            .hear_ending_branches(subject, vec![branch.reference()]);
        assert!(
            matches!(answer, Ok(BranchOwnershipAnswer::Reported)),
            "the node takes the word, found {answer:?}"
        );
    }
}

/// An owner asks every node that can have something of a branch before it ends the branch, also a
/// node that has no table. The node says what it has. Once it has answered about a branch that
/// drains, it starts nothing in that branch any more.
#[nervix_primitives::test]
async fn a_node_without_a_table_answers_and_starts_nothing_in_a_draining_branch() {
    let node = UnfollowedNode::new();
    let asked = [branch("acme", 4), branch("gamma", 5)];
    let acme = node.partition.count_ahead(&tenant("acme"), 4);
    let record = acme
        .start(WorkOrigin::Accepted)
        .expect("nothing says that the branch ends");

    let living = node.report(AskedStanding::Living, &asked);
    assert_eq!(living, [ONE_RECORD, NOTHING]);
    assert!(acme.is_living());

    let draining = node.report(AskedStanding::Draining, &asked);
    let still_there = [ONE_RECORD, NOTHING].map(|work| BranchWorkReport {
        draining: true,
        ..work
    });
    assert_eq!(draining, still_there);
    assert!(
        acme.start(WorkOrigin::Accepted).is_none(),
        "the owner heard that the branch has this one record here and nothing else"
    );
    let view = node.partition.service.view.load();
    assert!(
        view.work(&tenant("gamma"), 5).is_none(),
        "the node keeps nothing for a branch it has nothing of"
    );

    drop(record);
    let finished = node.report(AskedStanding::Draining, &asked[..1]);
    assert!(
        matches!(
            finished[..],
            [BranchWorkReport {
                draining: true,
                accepted: false,
                taken: 1,
                finished_at: Some(_),
                ..
            }]
        ),
        "the owner hears that the record is through, found {finished:?}"
    );
}

/// A node can hold a table that nobody keeps up to date: it read the table by itself, or its owner
/// has started again since and does not know that the node has one. The node gives the table back
/// at the owner's next question, even at one about no branch. From then on its entry points ask the
/// owner about every key. What they have in motion stays counted.
#[nervix_primitives::test]
async fn a_question_takes_back_a_table_that_nobody_keeps_up_to_date() {
    let node = UnfollowedNode::new();
    node.partition.replace(5, [(tenant("acme"), 4)]);
    let record = node
        .take_input("acme")
        .expect("the node goes by the owner's table")
        .expect("the table says that the branch lives");

    assert_eq!(node.report(AskedStanding::Living, &[]), []);
    let refused = node
        .take_input("acme")
        .expect_err("the node has no table to go by");
    assert!(
        matches!(refused.current_context(), BranchOwnershipError::Unavailable),
        "the entry point asks the owner for a place then, found {refused:?}"
    );
    let reported = node.report(AskedStanding::Living, &[branch("acme", 4)]);
    assert_eq!(reported, [ONE_RECORD]);
    drop(record);
}

/// A view can be given up at the very moment its owner asks, because another one takes its place.
/// Nobody goes by its counts any more, so the owner has to ask again.
#[nervix_primitives::test]
async fn a_question_to_a_view_that_was_given_up_is_asked_again() {
    let node = UnfollowedNode::new();
    node.partition.service.give_up();
    for standing in [AskedStanding::Living, AskedStanding::Draining] {
        let refused = node.ask(standing, &[branch("acme", 4)]);
        assert!(
            matches!(refused, Err(RemoteOperationFailure::NotReady { .. })),
            "nobody can tell what the node has in motion, found {refused:?}"
        );
    }
}

/// A route that ends waits for no owner. It goes by the last table the node had, until the owner
/// says that the branch takes nothing new any more.
#[nervix_primitives::test]
async fn an_ending_route_goes_by_the_table_that_was_given_back() {
    let node = UnfollowedNode::new();
    node.partition.replace(5, [(tenant("acme"), 4)]);
    node.report(AskedStanding::Living, &[]);
    let last = node
        .take_last_input("acme")
        .expect("the table that was given back names the branch");

    node.report(AskedStanding::Draining, &[branch("acme", 4)]);
    let refused = node
        .take_last_input("acme")
        .expect_err("the branch takes nothing new any more");
    assert!(
        matches!(refused.current_context(), BranchOwnershipError::Unnamed),
        "no table names a branch for the record, found {refused:?}"
    );
    drop(last);
}

/// A record whose branch drains waits until the branch is gone, and its node hears that only while
/// it goes by a table that the owner keeps up to date. So the wait also ends when the node gives
/// its table back, and when the partition has another owner. The owner is asked for a place then.
#[nervix_primitives::test]
async fn a_record_waits_for_a_draining_branch_only_by_a_table_that_is_kept_up_to_date() {
    type News = fn(&Runtime, &ParametrizerPartitionService);
    let news: [(&str, News); 3] = [
        ("the branch was removed", |runtime, service| {
            assert!(hear(runtime, service, &tenant("acme"), 1, Remove));
        }),
        ("the node gave its table back", |_, service| {
            let answer = service.work_of_living(&[], &FormerViews::default());
            assert_eq!(answer, Some(Vec::new()));
        }),
        ("another owner has the partition", |runtime, _| {
            ScheduledPartition::followed(PartitionEpochNumber::FIRST, node("node-3"))
                .install(runtime);
        }),
    ];
    let (domain, by_tenant, acme) = (domain("default"), by_tenant(), tenant("acme"));
    for (happened, hear_news) in news {
        let runtime = Runtime::default();
        schedule_parametrizer(&runtime, &domain);
        let service = ScheduledPartition::followed(PartitionEpochNumber::FIRST, node("node-2"))
            .install(&runtime);
        assert!(hear_table(&runtime, &service, 1, [(acme.clone(), 1)]));
        assert!(hear(&runtime, &service, &acme, 1, Drain));

        let mut waiting = pin!(runtime.wait_for_draining_branch(&domain, &by_tenant, &acme));
        assert!(
            poll!(&mut waiting).is_pending(),
            "the owner has no place for the key while its branch drains"
        );
        hear_news(&runtime, &service);
        assert!(
            poll!(&mut waiting).is_ready(),
            "{happened}, and the record still waits"
        );
    }
}

/// A node can be reading the owner's table while the owner asks it about branches. The table can be
/// older than the question then. What the owner said stands, and the node reads the table again.
#[nervix_primitives::test]
async fn a_table_that_was_read_before_a_question_is_not_taken_in() {
    let node = UnfollowedNode::new();
    let service = &node.partition.service;
    let former = FormerViews::default();
    let acme = node.partition.count_ahead(&tenant("acme"), 4);
    let read = |version, name: &str| {
        let owner = service.scheduled_owner.clone();
        owners_test_table(owner, version, [(tenant(name), 4)])
    };

    let heard = service.view.load().heard;
    let question = service.confirmation.begin_question();
    node.report(AskedStanding::Draining, &[branch("acme", 4)]);
    let overtaken = service.follow_own_reading(heard, question, read(5, "acme"), &former);
    assert_eq!(overtaken, OwnReading::Outdated);
    assert!(!acme.is_living(), "the owner drains the branch");

    let heard = service.view.load().heard;
    let question = service.confirmation.begin_question();
    let next = service.follow_own_reading(heard, question, read(6, "gamma"), &former);
    assert_eq!(next, OwnReading::Followed);
    assert!(acme.is_removed(), "the owner's table lacks the branch now");
}

/// The same for the question that sends a node to read the owner's table: whoever asked it gets no
/// answer before the node goes by a table.
#[nervix_primitives::test]
async fn whoever_needs_the_owners_table_waits_for_the_one_read_after_a_question() {
    let runtime = Runtime::default();
    let mut owner = SilentOwner::beside(&runtime).await;
    let partition = runtime.install_test_branch_partition_without_table(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        owner.node.clone(),
    );
    let reading = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let service = partition.service.clone();
        async move { runtime.refresh_partition_view(&service).await }
    });
    owner.until_asked().await;
    let greeting = partition
        .service
        .work_of_living(&[], &FormerViews::default());
    assert_eq!(greeting, Some(Vec::new()));
    owner.answer_with(8, [(tenant("acme"), 8)]);

    let read = reading.await.expect("nobody stops the reading");
    assert!(read.is_ok(), "the owner answers every question: {read:?}");
    let view = partition.service.view.load();
    assert_eq!(view.owner.as_ref(), Some(&owner.node));
    assert!(view.entry(&tenant("acme")).is_some());
}

/// A `BLOCKING` session that stopped reading holds back its relay until the branch of its rows takes
/// nothing new any more. The owner of the branch tells the session's node, and so does the node that
/// sent the rows. A node with the owner's table goes by that instead, for each branch the table
/// names or has yet to come to.
#[nervix_primitives::test]
async fn a_session_goes_by_the_owners_table_or_else_by_the_word_that_its_branch_ends() {
    let node = UnfollowedNode::new();
    let (acme, beta) = (branch("acme", 4), branch("beta", 5));
    let (of_acme, of_beta) = (node.count_read_rows(&acme), node.count_read_rows(&beta));
    let mut acme_drains = pin!(of_acme.drains());
    let mut beta_drains = pin!(of_beta.drains());
    assert!(poll!(&mut acme_drains).is_pending());
    assert!(poll!(&mut beta_drains).is_pending());

    node.report(AskedStanding::Draining, slice::from_ref(&acme));
    assert!(
        poll!(&mut acme_drains).is_ready(),
        "the owner said that the branch takes nothing new"
    );
    assert!(poll!(&mut beta_drains).is_pending());
    node.hear_of_ending(&beta);
    assert!(
        poll!(&mut beta_drains).is_ready(),
        "the node that sent the rows said that their branch takes nothing new"
    );

    node.partition.replace(8, [(tenant("beta"), 5)]);
    let newer = branch("gamma", 9);
    for branch in [&beta, &newer] {
        let count = node.count_read_rows(branch);
        node.hear_of_ending(branch);
        assert!(
            count.is_living(),
            "the owner's table says that {branch:?} lives, or is yet to say what becomes of it"
        );
    }
    let passed = node.count_read_rows(&branch("delta", 7));
    assert!(
        passed.is_removed(),
        "the owner's table has come as far as the branch and does not name it"
    );
}

/// While the partition count changes, a branch that a table does not name can still be in another
/// partition, so the table says nothing about it. Rows of a branch that is over in all of them can
/// reach a session then. The word of the node that sent them ends what the session waits for.
#[test]
fn a_session_hears_of_the_end_of_a_branch_while_the_partition_count_changes() {
    let growing = GrowingCount::start();
    let GrowingCount {
        runtime,
        moving,
        holder,
        claimant,
    } = &growing;
    assert!(hear_table(runtime, holder, 40, []));
    assert!(hear_table(runtime, claimant, 50, [(tenant("acme"), 3)]));
    let former = runtime.former_views(claimant);
    let ended = NamedBranch {
        key: moving.clone(),
        incarnation: 7,
    };
    let count = claimant
        .count_for_readers(moving, 7, &former)
        .expect("the node goes by the view of this partition");
    assert!(count.is_living(), "no table here says that it is over");

    claimant.hear_of_ending(slice::from_ref(&ended), &former);
    assert!(!count.is_living(), "the session's wait is over");
    assert!(hear_table(runtime, claimant, 51, [(tenant("acme"), 3)]));
    assert!(
        claimant.view.load().work(moving, 7).is_none(),
        "the next table does not name the branch either, so nothing is kept for it"
    );
}

/// A node can have counted a branch in the view of another partition, or of another epoch. Whoever
/// looks for finished branches of a partition looks in that partition's own view, so the owner's
/// question takes the count over there.
#[test]
fn a_question_finds_what_was_counted_in_another_view() {
    let growing = GrowingCount::start();
    let GrowingCount {
        runtime,
        moving,
        holder,
        ..
    } = &growing;
    let part = restored(runtime, moving, 7);
    let output = part
        .start(WorkOrigin::Generated)
        .expect("nothing says that the branch ends");
    assert!(holder.view.load().work(moving, 7).is_none());

    let asked = NamedBranch {
        key: moving.clone(),
        incarnation: 7,
    };
    let former = runtime.former_views(holder);
    let answer = holder
        .work_of_draining(slice::from_ref(&asked), &former)
        .expect("the node goes by the view of this partition");
    let expected = nervix_branches::NodeWork {
        draining: true,
        generated: true,
        taken: 1,
        ..nervix_branches::NodeWork::UNKNOWN
    };
    assert_eq!(answer, [expected]);
    assert_counts_in(holder, moving, 7, &part);
    drop(output);
}

/// A node without the owner's table hears that a branch drains, but not that it lives on, as it does
/// when the partition got another owner in between. So the next rows for a session start with a count
/// of their own. The old one stays while somebody uses it, once it has taken something, and where the
/// owner's table names the branch.
#[nervix_primitives::test]
async fn rows_for_a_session_start_anew_once_nobody_uses_the_count_that_heard_of_the_end() {
    let node = UnfollowedNode::new();
    let (acme, gamma) = (branch("acme", 4), branch("gamma", 5));
    let read = node.count_read_rows(&acme);
    assert!(
        node.count_read_rows(&acme).is(&read),
        "the rows of a branch share its one count"
    );
    node.hear_of_ending(&acme);
    assert!(
        node.count_read_rows(&acme).is(&read),
        "a session still goes by this count"
    );
    drop(read);
    assert!(node.count_read_rows(&acme).is_living());

    let taken = node.partition.count_ahead(&gamma.key, gamma.incarnation);
    drop(taken.start(WorkOrigin::Accepted));
    drop(taken);
    node.hear_of_ending(&gamma);
    assert!(
        !node.count_read_rows(&gamma).is_living(),
        "the owner compares how much the node took of the branch between two questions"
    );

    node.partition.replace(8, [(tenant("beta"), 8)]);
    node.partition.publish(9, [(tenant("beta"), 8, Drain)]);
    assert!(
        !node.count_read_rows(&branch("beta", 8)).is_living(),
        "the owner's table says that the branch drains"
    );
}

/// A node counts each branch whose rows its sessions read, and no table may ever end those counts.
/// The view leaves out the ones that nobody uses, and keeps the others.
#[nervix_primitives::test]
async fn a_view_keeps_no_counts_that_nobody_uses() {
    for has_table in [false, true] {
        let node = UnfollowedNode::new();
        if has_table {
            node.partition.replace(5, [(tenant("beta"), 5)]);
        }
        let read = node.count_read_rows(&branch("read", 6));
        let taken = node.partition.count_ahead(&tenant("taken"), 7);
        drop(taken.start(WorkOrigin::Accepted));
        drop(taken);
        for passed in 0..1_000 {
            let name = format!("passed-{passed}");
            let count = node.count_read_rows(&branch(&name, 8));
            assert!(count.is_living());
        }

        let view = node.partition.service.view.load();
        assert!(
            view.branches.len() < 10,
            "a view with a table ({has_table}) keeps {} keys, and three of them are in use",
            view.branches.len()
        );
        assert_counts_in(&node.partition.service, &tenant("read"), 6, &read);
        let taken = view
            .work(&tenant("taken"), 7)
            .expect("a count that took something stays, although nobody holds it");
        assert_eq!(taken.read().taken, 1);
        assert_eq!(view.entry(&tenant("beta")).is_some(), has_table);
    }
}
