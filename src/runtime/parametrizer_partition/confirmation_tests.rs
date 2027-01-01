//! When a node may go by the table of a partition that another node owns.
//!
//! Layer: test harness.
//! - **Owns.** Which question's answer is enough for a caller, what else than an answer makes a
//!   table good enough, what a node that missed changes holds once its table is confirmed, which
//!   partitions a unit asks about, what ends a question whose owner is away or refuses, when
//!   whoever lists a partition's branches may go by the table of the node and when whoever changes
//!   their state may, and the owner's complete table as the tests of other modules have it reach a
//!   node.
//! - **Depends on.** The production questions, a partition's owner and follower on two nodes over
//!   loopback transports, and a node that applies the schedules of a partition transition.
//! - **Must not know.** What a unit does with the branches it compares with a table.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::{Pin, pin};

use futures_util::{FutureExt as _, future::join};
use nervix_interconnect::{BranchTableEntryWire, BranchTableStanding};
use nervix_models::{ParametrizerPartitionEpoch, ResolvedParametrizerPartitions, ScheduledDomain};
use nervix_primitives::{
    sync::{
        Semaphore,
        atomic::{AtomicU64, Ordering},
    },
    time::timeout,
};

use super::{
    super::{
        counted_view::FormerViews,
        follower_tests::{HANG_GUARD, NO_MAINTENANCE_TICK, OwnerAndFollower, by_tenant},
        tenant_order,
        test_fixtures::{owners_test_table, test_table_start},
        transition_tests::{
            TestNode, changed_epoch, direct, elsewhere, first_epoch, local, scheduled,
            with_partition_on,
        },
    },
    *,
};
use crate::runtime::test_fixtures::{domain, named};

impl TableConfirmation {
    /// Waits until this node asked the owner something that is yet to be answered, and returns its
    /// last question.
    pub(in crate::runtime::parametrizer_partition) async fn until_unanswered(&self) -> u64 {
        let answered = *self.confirmed.borrow();
        let mut asked = self.asked.subscribe();
        *asked
            .wait_for(|asked| *asked > answered)
            .await
            .verified("this confirmation keeps its sender for as long as it is borrowed")
    }
}

impl TestBranchPartition {
    /// The owner brings this node its complete table, which holds `branches` at `version`, as it
    /// does when this node missed something. It answers whatever was asked before that.
    pub(in crate::runtime) async fn receive_complete_table(
        &self,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let table = owners_test_table(self.service.scheduled_owner.clone(), version, branches);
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
            standing: BranchTableStanding::Released,
            wasm: BranchWasmStates::none(),
        };
        let table = OwnersTable {
            owner: self.service.scheduled_owner.clone(),
            start: test_table_start(),
            table: BranchTable::from_wire(tenant_order(), version, vec![leaving])
                .assured("the key of a test branch is valid"),
        };
        self.receive_table(&table).await;
    }

    async fn receive_table(&self, table: &OwnersTable) {
        let owner = self.service.scheduled_owner.clone();
        let news = BranchPublicationRequest::ReplaceTable {
            subject: self.service.subject.clone(),
            version: table.table.version,
        };
        let held = self
            .service
            .take_news(&owner, &news, FormerViews::default, |_version| async {
                Ok(table.clone())
            })
            .await
            .assured("a follower takes the table of the partition's scheduled owner");
        assert_eq!(held.version, Some(table.table.version));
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

/// An owner that answers a question once the test lets it.
struct AskedOwner {
    questions: AtomicU64,
    answers: Semaphore,
}

impl AskedOwner {
    fn new() -> Self {
        Self {
            questions: AtomicU64::new(0),
            answers: Semaphore::new(0),
        }
    }

    async fn ask(&self) -> TableAnswer {
        self.questions.fetch_add(1, Ordering::SeqCst);
        self.answers
            .acquire()
            .await
            .assured("this test keeps its owner's answers open")
            .forget();
        TableAnswer::Confirmed
    }

    fn answer(&self) {
        self.answers.add_permits(1);
    }

    fn questions(&self) -> u64 {
        self.questions.load(Ordering::SeqCst)
    }
}

/// Whether `waiting` has returned, as far as it can go now.
fn has_returned<Waiting: Future<Output = ()>>(waiting: &mut Pin<&mut Waiting>) -> bool {
    waiting.as_mut().now_or_never().is_some()
}

/// The owner may have answered a question before a unit restored its branches, although the answer
/// arrives after that. So a unit needs the answer to a question that was asked since, and all units
/// that wait together share that one.
#[nervix_primitives::test]
async fn an_answer_is_enough_for_whoever_called_before_its_question() {
    let table = TableConfirmation::new();
    let owner = AskedOwner::new();
    let mut first = pin!(table.confirm(table.next_question(), || owner.ask()));
    assert!(!has_returned(&mut first));
    assert_eq!(owner.questions(), 1);

    let mut second = pin!(table.confirm(table.next_question(), || owner.ask()));
    let mut third = pin!(table.confirm(table.next_question(), || owner.ask()));
    assert!(!has_returned(&mut second));
    assert!(!has_returned(&mut third));
    assert_eq!(owner.questions(), 1, "one question at a time is on its way");

    owner.answer();
    assert!(has_returned(&mut first));
    assert!(
        !has_returned(&mut second),
        "the first question was asked before this call"
    );
    assert_eq!(owner.questions(), 2);

    owner.answer();
    assert!(has_returned(&mut second));
    assert!(has_returned(&mut third));
    assert_eq!(
        owner.questions(),
        2,
        "the second question was asked after both had called"
    );
}

/// A unit can end while it is the one that asks. Whoever waits beside it asks then.
#[nervix_primitives::test]
async fn a_caller_that_leaves_its_question_leaves_the_turn_to_the_next() {
    let table = TableConfirmation::new();
    let owner = AskedOwner::new();
    let mut leaving = Box::pin(table.confirm(table.next_question(), || owner.ask()));
    assert!(leaving.as_mut().now_or_never().is_none());
    let mut waiting = pin!(table.confirm(table.next_question(), || owner.ask()));
    assert!(!has_returned(&mut waiting));

    drop(leaving);
    owner.answer();
    assert!(has_returned(&mut waiting));
    assert_eq!(owner.questions(), 2);
}

/// A question that brought no confirmation decides nothing.
#[nervix_primitives::test]
async fn a_question_without_an_answer_is_asked_again() {
    let table = TableConfirmation::new();
    let questions = AtomicU64::new(0);
    table
        .confirm(table.next_question(), || async {
            match questions.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => TableAnswer::Unconfirmed,
                _ => TableAnswer::Confirmed,
            }
        })
        .await;
    assert_eq!(questions.load(Ordering::SeqCst), 3);
}

/// The owner's complete table can reach the node while a question about it cannot be answered. It
/// is the table the owner had after the node began to read it, so it answers whoever asked before.
#[nervix_primitives::test]
async fn the_owners_complete_table_answers_what_was_asked_before_its_read_began() {
    let table = TableConfirmation::new();
    let owner = AskedOwner::new();
    let mut before = pin!(table.confirm(table.next_question(), || owner.ask()));
    assert!(!has_returned(&mut before));
    let read_began = table.begin_question();
    let mut after = pin!(table.confirm(table.next_question(), || owner.ask()));
    assert!(!has_returned(&mut after));

    table.owner_answered(read_began);
    assert!(has_returned(&mut before));
    assert!(
        !has_returned(&mut after),
        "the owner may have gone on before this call and after it sent the table"
    );
    assert_eq!(owner.questions(), 2);

    owner.answer();
    assert!(has_returned(&mut after));
}

/// Units restore branches one after another, and each needs the answer to a question that was asked
/// after it had. Whoever lists the branches waits for the last of them. The complete table that the
/// node reads by itself is as good as an answer.
#[nervix_primitives::test]
async fn a_table_stays_unanswered_until_every_unit_has_the_answer_it_needs() {
    let table = TableConfirmation::new();
    assert_eq!(table.unanswered(), None, "no unit restored a branch");
    let first = table.need_answer();
    assert_eq!(table.unanswered(), Some(first));

    let asked = table.begin_question();
    let second = table.need_answer();
    table.owner_answered(asked);
    assert!(table.is_current(first));
    assert_eq!(
        table.unanswered(),
        Some(second),
        "the second unit restored its branches after the question was asked"
    );

    let read_began = table.begin_question();
    table.table_read(read_began);
    assert_eq!(table.unanswered(), None);
}

/// A unit takes a branch over that no table tells of while the partition count changes, and another
/// unit does so while the node looks for the first branch. The search settles only the doubt that
/// there was as it began, also when it asked this table's owner nothing before the second.
#[nervix_primitives::test]
async fn a_search_settles_only_the_doubts_from_before_it_began() {
    let table = TableConfirmation::new();
    table.enter_change(None);
    let doubts = table
        .doubts()
        .assured("the partition takes part in a change");
    assert!(!doubts.are_open(), "no unit took a branch over");
    let first = table.need_answer();
    assert!(doubts.are_open());

    let first_search = doubts.raised();
    assert_eq!(table.need_answer(), first, "nothing was asked in between");
    doubts.settle(first_search);
    assert!(
        doubts.are_open(),
        "the second branch can have moved before the search came to it"
    );

    doubts.settle(doubts.raised());
    assert!(!doubts.are_open());
    doubts.settle(first_search);
    assert!(
        !doubts.are_open(),
        "a search that ends later takes nothing back"
    );
}

/// Another owner takes the partition over during the change. A unit that got hold of the former
/// table before that finds out later that it lacks a branch. The next table is in doubt too, until
/// one search settles it for both.
#[nervix_primitives::test]
async fn the_next_owners_table_is_in_doubt_with_the_former_one() {
    let former = TableConfirmation::new();
    former.enter_change(None);
    let next = TableConfirmation::new();
    next.enter_change(Some(&former));
    let in_doubt = |table: &TableConfirmation| {
        let doubts = table
            .doubts()
            .assured("the partition takes part in a change");
        doubts.are_open()
    };
    assert!(!in_doubt(&next), "no unit here has an unknown branch");

    former.need_answer();
    assert!(in_doubt(&next));
    let doubts = former
        .doubts()
        .assured("the partition takes part in a change");
    doubts.settle(doubts.raised());
    assert!(!in_doubt(&next));
}

/// A unit takes a branch over that only another partition's table tells of. Whoever changes the state
/// of all branches this table names needs an answer to a question that was asked after that. Whoever
/// only lists them goes on.
#[nervix_primitives::test]
async fn a_table_that_has_to_be_confirmed_for_a_change_can_be_listed_meanwhile() {
    let table = TableConfirmation::new();
    assert!(table.serves_changes(), "no unit took a branch over");

    let asked = table.begin_question();
    table.need_answer_to_change();
    table.owner_answered(asked);
    assert!(
        !table.serves_changes(),
        "the owner was asked before the unit took the branch over"
    );
    assert_eq!(table.unanswered(), None);

    let read_began = table.begin_question();
    table.table_read(read_began);
    assert!(table.serves_changes());
}

/// The tables of the follower of `nodes` that the branches of its unit are in.
fn tables_of(nodes: &OwnerAndFollower) -> FollowedTables {
    let UnitTables { own, others } = nodes.follower.runtime.followed_partition_tables(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        None,
    );
    assert!(
        others.is_empty(),
        "one partition has all branches while its count does not change"
    );
    assert!(!own.is_empty(), "the follower goes by its owner's table");
    own
}

/// Has the owner confirm the follower's table, as a unit there does that restored branches.
async fn confirm(nodes: &OwnerAndFollower) {
    let runtime = &nodes.follower.runtime;
    let tables = tables_of(nodes);
    assert!(
        !tables.are_current(),
        "nothing said yet whether the table is still the owner's"
    );
    timeout(HANG_GUARD, tables.confirm(runtime))
        .await
        .expect("the owner confirms its follower's table");
    assert!(tables.are_current());
}

/// The follower missed that one branch ended and that another began. Nobody on its node knows that.
/// Nothing but the question brings it the owner's table here.
#[nervix_primitives::test]
async fn a_follower_holds_what_was_decided_once_its_table_is_confirmed() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    nodes.place("acme", 1).await;
    nodes.place("beta", 2).await;
    nodes.follower_goes_out_of_reach();
    nodes.place("gamma", 3).await;
    nodes.follower_comes_back();
    assert!(
        !nodes.followed().contains_key("gamma"),
        "the follower does not know yet that it missed something"
    );

    confirm(&nodes).await;
    nodes.assert_follower_knows_what_was_decided().await;
}

/// The follower missed that `gamma` began, and a unit there restores its branches, of which `gamma`
/// can be one. Nobody lists the branches by the follower's table from then on. Whoever has to has
/// the owner asked, and so goes on although the unit has ended before it asked.
#[nervix_primitives::test]
async fn whoever_lists_the_branches_waits_for_the_answer_a_unit_needs() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    nodes.place("acme", 1).await;
    nodes.follower_goes_out_of_reach();
    nodes.place("gamma", 3).await;
    nodes.follower_comes_back();
    let runtime = &nodes.follower.runtime;
    let domain = domain("default");
    let parametrizer = by_tenant();
    let listed = || runtime.settled_branch_table(&domain, &parametrizer, Unit::SINGLE);
    let outdated = listed().assured("no unit there restored a branch");

    drop(tables_of(&nodes));
    let refused = listed().err().assured("nobody has confirmed the table yet");
    assert!(matches!(
        refused.current_context(),
        BranchOwnershipError::TablePending
    ));
    let settled = runtime.until_branch_table_settles(&domain, &parametrizer, Unit::SINGLE);
    let settled = timeout(HANG_GUARD, settled)
        .await
        .expect("the owner answers whoever asks it")
        .assured("the follower has the partition");
    nodes.assert_follower_knows_what_was_decided().await;
    assert_eq!(outdated.branches.len(), 1);
    assert_eq!(settled.branches.len(), 2);
}

/// Branches of a busy partition come and go all the time, and each of these changes wakes whoever
/// waits for the table. One that settles nothing leaves the question on its way to the owner. If it
/// called the question off, the next change could call off the next question too, and so on.
#[nervix_primitives::test]
async fn a_branch_that_begins_meanwhile_calls_no_question_off() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    nodes.place("acme", 1).await;
    let follower = nodes.follower.service();
    drop(tables_of(&nodes));

    // The owner decides about `beta` before it takes the question, so the follower hears of `beta`
    // before it has the answer.
    let owner = nodes.owner.service();
    let busy = owner.owner.lock().await;
    let mut begun = pin!(nodes.place("beta", 2));
    assert!(!has_returned(&mut begun), "the owner is busy");
    let domain = domain("default");
    let parametrizer = by_tenant();
    let mut settled = pin!(nodes.follower.runtime.until_branch_table_settles(
        &domain,
        &parametrizer,
        Unit::SINGLE
    ));
    assert!(settled.as_mut().now_or_never().is_none());
    let after_this_question = follower.confirmation.next_question();
    drop(busy);

    let ((), settled) = timeout(HANG_GUARD, join(begun, settled))
        .await
        .expect("the owner answers once `beta` has begun");
    let settled = settled.assured("the follower has the partition");
    assert_eq!(settled.branches.len(), 2);
    assert_eq!(
        follower.confirmation.next_question(),
        after_this_question,
        "one question was enough"
    );
}

/// A follower that missed nothing gets nothing.
#[nervix_primitives::test]
async fn a_table_that_lacks_nothing_is_confirmed_as_it_is() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    nodes.place("acme", 1).await;
    let held = nodes.follower.service().view.load_full();

    confirm(&nodes).await;
    assert!(
        StdArc::ptr_eq(&held, &nodes.follower.service().view.load_full()),
        "the owner sent no table"
    );
}

/// A node that just installed the partition holds no table of it at all.
#[nervix_primitives::test]
async fn a_follower_without_a_table_gets_it_as_it_asks() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    nodes.follower_goes_out_of_reach();
    nodes.place("acme", 1).await;
    nodes.follower_comes_back();
    assert_eq!(nodes.follower.service().held_table().version, None);

    confirm(&nodes).await;
    nodes.assert_follower_knows_what_was_decided().await;
}

/// The owner's node may not have installed the partition yet. It refuses then, and is asked again.
#[nervix_primitives::test]
async fn an_owner_that_refuses_is_asked_again() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    let service = nodes.owner.service();
    let installed = &nodes.owner.runtime.inner.parametrizer_partitions;
    let key = partition_key(&service.subject);
    installed.remove(&key);
    let runtime = &nodes.follower.runtime;
    let tables = tables_of(&nodes);
    let mut asking = pin!(tables.confirm(runtime));
    let few_retries = runtime
        .branch_follow_retry_interval()
        .checked_mul(3)
        .assured("three times a poll interval is a short time");
    assert!(
        timeout(few_retries, asking.as_mut()).await.is_err(),
        "nobody else can confirm the table"
    );

    installed.insert(key, service);
    timeout(HANG_GUARD, asking)
        .await
        .expect("the owner confirms the table once its node installed the partition");
    nodes.place("acme", 1).await;
    nodes.assert_follower_knows_what_was_decided().await;
}

/// The owner of a partition tells the nodes that follow it of its next change only. So a node that
/// returned has no table of a partition that another node decides about, and whoever waited there to
/// be told would wait for as long as no record comes. It asks the owner, and asks again when the
/// owner cannot answer yet.
#[nervix_primitives::test]
async fn whoever_lists_the_branches_asks_for_a_table_the_node_has_not_got() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    nodes.follower_goes_out_of_reach();
    nodes.place("acme", 1).await;
    nodes.follower_comes_back();
    assert_eq!(nodes.follower.service().held_table().version, None);
    let service = nodes.owner.service();
    let installed = &nodes.owner.runtime.inner.parametrizer_partitions;
    let key = partition_key(&service.subject);
    installed.remove(&key);
    let runtime = &nodes.follower.runtime;
    let domain = domain("default");
    let parametrizer = by_tenant();
    let settled = runtime.until_branch_table_settles(&domain, &parametrizer, Unit::SINGLE);
    let mut settled = pin!(settled);
    let few_retries = runtime
        .branch_follow_retry_interval()
        .checked_mul(3)
        .assured("three times a poll interval is a short time");
    assert!(
        timeout(few_retries, settled.as_mut()).await.is_err(),
        "nobody else has the table"
    );

    installed.insert(key, service);
    let settled = timeout(HANG_GUARD, settled)
        .await
        .expect("the owner is asked, for it sends nothing by itself")
        .assured("the follower has the partition");
    assert_eq!(settled.branches.len(), 1);
    nodes.assert_follower_knows_what_was_decided().await;
}

/// While the owner is away, nobody can say what the table lacks. Its return ends the wait.
#[nervix_primitives::test]
async fn a_question_waits_for_an_owner_that_is_away() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    let owner = nodes.owner.service().scheduled_owner.clone();
    let this: ClusterNodeName = named("node-2");
    let only_this = BTreeSet::from([this.clone()]);
    nodes.follower.transport.replace_live_nodes(&only_this);
    let tables = tables_of(&nodes);
    let mut asking = pin!(tables.confirm(&nodes.follower.runtime));
    assert!(!has_returned(&mut asking));

    nodes
        .follower
        .transport
        .replace_live_nodes(&BTreeSet::from([this, owner.clone()]));
    nodes.follower.transport.register_outbound_target(
        owner,
        nervix_models::NodeEndpoint::from(nodes.owner.transport.local_addr()),
    );
    timeout(HANG_GUARD, asking)
        .await
        .expect("the owner that is back confirms the table");
}

/// `epoch` of the test domain with every partition in `away` on a node that is never there.
fn with_partitions_away(epoch: &ParametrizerPartitionEpoch, away: &[u32]) -> ScheduledDomain {
    let mut scheduled = scheduled(epoch);
    for partition in away {
        scheduled = with_partition_on(scheduled, Unit::partition(*partition), elsewhere());
    }
    scheduled
}

/// What a unit in the change of `from` to `to` partitions goes by.
fn transition(
    from: ResolvedParametrizerPartitions,
    epoch: &ParametrizerPartitionEpoch,
    unit: Unit,
) -> UnitPartitionTransition {
    UnitPartitionTransition {
        parametrizer: by_tenant(),
        epoch: epoch.number,
        current: RelayPartitioning::of_partitions(epoch.partitions),
        previous: RelayPartitioning::of_partitions(from),
        holding: Default::default(),
        unit,
    }
}

/// The partitions whose table `tables` asks about, each with its epoch.
fn asked_about(tables: &FollowedTables) -> BTreeSet<(Unit, PartitionEpochNumber)> {
    let mut asked = BTreeSet::new();
    for table in &tables.tables {
        let subject = &table.service.subject;
        asked.insert((subject.unit, subject.epoch));
    }
    assert_eq!(
        asked.len(),
        tables.tables.len(),
        "each table is asked about once"
    );
    asked
}

/// While the partition count changes, a branch may still belong to a partition of the previous
/// count, so a unit asks about all of them. The table of its own partition alone decides about the
/// keys the new count gives it, so the others are asked about apart. It asks nobody about what its
/// own node decides.
#[nervix_primitives::test]
async fn a_unit_asks_about_every_partition_that_can_hold_its_branches() {
    let node = TestNode::start().await;
    let epoch = changed_epoch(direct(3), direct(2));
    node.apply(&with_partitions_away(&epoch, &[1, 2])).await;
    let tables = |unit, transition| {
        node.runtime
            .followed_partition_tables(&domain("default"), &by_tenant(), unit, transition)
    };

    let decided_here = tables(Unit::partition(0), None);
    assert!(decided_here.own.is_empty() && decided_here.others.is_empty());
    let followed = tables(Unit::partition(1), None);
    assert_eq!(
        asked_about(&followed.own),
        BTreeSet::from([(Unit::partition(1), epoch.number)])
    );
    assert!(followed.others.is_empty());

    let first = transition(direct(3), &epoch, Unit::partition(0));
    let first = tables(Unit::partition(0), Some(&first));
    assert!(
        first.own.is_empty(),
        "this node decides the unit's own partition"
    );
    assert_eq!(
        asked_about(&first.others),
        BTreeSet::from([
            (Unit::partition(1), epoch.number),
            (Unit::partition(2), epoch.number)
        ])
    );
    let second = transition(direct(3), &epoch, Unit::partition(1));
    let second = tables(Unit::partition(1), Some(&second));
    assert_eq!(
        asked_about(&second.own),
        BTreeSet::from([(Unit::partition(1), epoch.number)])
    );
    assert_eq!(
        asked_about(&second.others),
        BTreeSet::from([(Unit::partition(2), epoch.number)])
    );
}

/// A node installs the partitions of a plan before it routes by that plan. A unit goes by the
/// tables of the plan in place until then, and by the new ones right after.
#[nervix_primitives::test]
async fn a_unit_asks_about_the_partitions_of_the_plan_that_is_being_installed() {
    let node = TestNode::start().await;
    let before = first_epoch(direct(2));
    node.apply(&with_partitions_away(&before, &[1])).await;
    let next = changed_epoch(direct(2), direct(3));
    let revision = ExecutionRevision::from_scheduled(&with_partitions_away(&next, &[1]))
        .assured("the test fixture schedules a complete domain revision");
    node.runtime.install_state_identities(&revision);
    node.runtime
        .install_parametrizer_partitions(&domain("default"), &revision, &local())
        .await
        .assured("the partitions of the next plan install");

    let unit = Unit::partition(1);
    let tables =
        node.runtime
            .followed_partition_tables(&domain("default"), &by_tenant(), unit, None);
    assert_eq!(
        asked_about(&tables.own),
        BTreeSet::from([(unit, before.number), (unit, next.number)])
    );
    assert!(tables.others.is_empty());
}

/// The owner of a partition may never come back. The plan that gives the partition another owner
/// ends the question, since the table of that owner is on its way to this node by then.
#[nervix_primitives::test]
async fn a_plan_with_another_owner_ends_the_question() {
    let node = TestNode::start().await;
    let epoch = first_epoch(direct(2));
    node.apply(&with_partitions_away(&epoch, &[1])).await;
    let tables = node.runtime.followed_partition_tables(
        &domain("default"),
        &by_tenant(),
        Unit::partition(1),
        None,
    );
    let mut asking = pin!(tables.own.confirm(&node.runtime));
    assert!(
        !has_returned(&mut asking),
        "the owner of the partition is away"
    );

    // Another plan that leaves the partition where it is ends nothing.
    node.apply(&with_partitions_away(&epoch, &[1])).await;
    assert!(!has_returned(&mut asking));

    node.apply(&with_partitions_away(&epoch, &[])).await;
    timeout(HANG_GUARD, asking)
        .await
        .expect("this node owns the partition now");
}

/// Whoever lists the branches of a partition may wait for the word of an owner that never comes
/// back. The next plan gives the partition another owner, whose table takes the place of the one
/// that nobody confirmed. Here the new owner is this node itself, so nothing is left to wait for.
#[nervix_primitives::test]
async fn a_plan_with_another_owner_settles_the_table() {
    let node = TestNode::start().await;
    let epoch = first_epoch(direct(2));
    node.apply(&with_partitions_away(&epoch, &[1])).await;
    let domain = domain("default");
    let parametrizer = by_tenant();
    let unit = Unit::partition(1);
    drop(
        node.runtime
            .followed_partition_tables(&domain, &parametrizer, unit, None),
    );
    let settled = node
        .runtime
        .until_branch_table_settles(&domain, &parametrizer, unit);
    let mut settled = pin!(settled);
    assert!(
        settled.as_mut().now_or_never().is_none(),
        "the owner of the partition is away"
    );

    node.apply(&with_partitions_away(&epoch, &[])).await;
    timeout(HANG_GUARD, settled)
        .await
        .expect("this node owns the partition now")
        .assured("this node has the partition");
}

/// A statement that changes state may wait for the word of an owner that never comes back. The next
/// plan gives the partition another owner, and the statement goes by the word of that one. Here this
/// is the node itself, so nothing is left to ask. A plan without the partition leaves nothing to go
/// by.
#[nervix_primitives::test]
async fn a_statement_waits_for_the_owner_that_the_next_plan_names() {
    let node = TestNode::start().await;
    let epoch = first_epoch(direct(2));
    node.apply(&with_partitions_away(&epoch, &[1])).await;
    let domain = domain("default");
    let parametrizer = by_tenant();
    let unit = Unit::partition(1);
    let confirmed = || {
        node.runtime
            .confirm_partition_table(&domain, &parametrizer, unit)
    };
    let mut waiting = pin!(confirmed());
    assert!(
        waiting.as_mut().now_or_never().is_none(),
        "the owner of the partition is away"
    );

    node.apply(&with_partitions_away(&epoch, &[])).await;
    timeout(HANG_GUARD, waiting)
        .await
        .expect("this node owns the partition now")
        .assured("this node has the partition");
    let asked = confirmed().now_or_never();
    assert!(asked.is_some(), "a node asks nobody about what it decides");

    node.runtime.clear_parametrizer_partitions(&domain).await;
    let refused = timeout(HANG_GUARD, confirmed())
        .await
        .expect("a partition the node has not got is no reason to wait")
        .err()
        .assured("the node has no partition any more");
    assert!(matches!(
        refused.current_context(),
        BranchOwnershipError::Unavailable
    ));
}

/// The end of a change of the partition count takes partitions out of the plan. Their services stay
/// on the node until the whole cluster runs that plan, and nothing announces when they go.
#[nervix_primitives::test]
async fn a_plan_without_the_partition_ends_the_question() {
    let node = TestNode::start().await;
    let changing = changed_epoch(direct(3), direct(2));
    node.apply(&with_partitions_away(&changing, &[2])).await;
    let in_transition = transition(direct(3), &changing, Unit::partition(0));
    let tables = node.runtime.followed_partition_tables(
        &domain("default"),
        &by_tenant(),
        Unit::partition(0),
        Some(&in_transition),
    );
    let mut asking = pin!(tables.others.confirm(&node.runtime));
    assert!(!has_returned(&mut asking));

    let mut changed = changing.clone();
    changed.transition = None;
    node.apply(&scheduled(&changed)).await;
    timeout(HANG_GUARD, asking)
        .await
        .expect("no unit goes by the partition any more");
}
