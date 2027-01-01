use meticulous::ResultExt as _;
use nervix_models::DomainName;

use super::*;
use crate::runtime::test_fixtures::string_branch_key;

const VIEW: ViewGeneration = ViewGeneration(1);
const LATER_VIEW: ViewGeneration = ViewGeneration(2);

fn second(second: i64) -> Timestamp {
    Timestamp::from_unix_nanos(second * 1_000_000_000)
}

fn unreadable_clock() -> DomainClockLifecycle {
    DomainClockLifecycle::new(DomainName::parse("default").assured("a valid fixture domain"))
}

fn clock_at(instant: Timestamp) -> DomainClockLifecycle {
    let clock = unreadable_clock();
    clock.install_held(instant);
    clock
}

fn branch(tenant: &str, clock: &DomainClockLifecycle) -> BranchWork {
    let key = string_branch_key("tenant", tenant).assured("one string field forms a concrete key");
    BranchWork::new(key, 7, VIEW, clock.clone())
}

fn start(branch: &BranchWork, origin: WorkOrigin) -> BranchHold {
    branch
        .start(origin)
        .assured("a living branch takes input and makes output")
}

/// A living branch with nothing in motion that has taken `taken` holds and finished the last
/// accepted one at `finished_at`.
fn at_rest(taken: u64, finished_at: Option<Timestamp>) -> NodeWork {
    NodeWork {
        taken,
        finished_at,
        ..NodeWork::UNKNOWN
    }
}

#[test]
fn an_accepted_message_counts_until_its_last_holder_lets_go() {
    let clock = clock_at(second(10));
    let branch = branch("acme", &clock);
    assert_eq!(branch.read(), at_rest(0, None));

    let hold = start(&branch, WorkOrigin::Accepted);
    let copy = hold.clone();
    let next_part = branch.carry_on(WorkOrigin::Accepted);
    drop(hold);
    drop(copy);
    assert!(
        branch.read().accepted,
        "the next part of the branch took the message before the previous one let go"
    );
    clock.install_held(second(25));
    drop(next_part);
    assert_eq!(branch.read(), at_rest(2, Some(second(25))));
}

#[test]
fn what_a_branch_makes_by_itself_is_in_motion_and_does_not_touch_its_idle_time() {
    let clock = clock_at(second(10));
    let branch = branch("acme", &clock);
    drop(start(&branch, WorkOrigin::Accepted));
    clock.install_held(second(40));

    let output = start(&branch, WorkOrigin::Generated);
    let read = branch.read();
    assert!(read.generated && !read.accepted);
    drop(output);
    assert_eq!(branch.read(), at_rest(2, Some(second(10))));
}

/// Whether `looking` was woken since the last call.
fn was_woken(looking: &Notify) -> bool {
    futures_util::FutureExt::now_or_never(looking.notified()).is_some()
}

#[test]
fn a_draining_branch_finishes_what_it_has_and_starts_nothing() {
    let looking = Arc::new(Notify::new());
    let branch = branch("acme", &clock_at(second(10)));
    let held = start(&branch, WorkOrigin::Accepted);

    branch.decide(VIEW, BranchStanding::Draining(looking.clone()));
    assert!(branch.start(WorkOrigin::Accepted).is_none());
    assert!(branch.start(WorkOrigin::Generated).is_none());
    let result = branch.carry_on(held.origin());
    drop(held);
    assert!(
        !branch.take_finished(VIEW) && !was_woken(&looking),
        "the branch still has the message it made of the first one"
    );

    drop(result);
    assert!(was_woken(&looking));
    assert!(branch.take_finished(VIEW));
    assert!(
        !branch.take_finished(VIEW),
        "a finished branch is looked at once"
    );
    assert!(branch.read().draining);
}

#[test]
fn a_branch_that_lives_again_is_not_a_finished_one() {
    let looking = Arc::new(Notify::new());
    let branch = branch("acme", &clock_at(second(10)));
    let held = start(&branch, WorkOrigin::Accepted);
    branch.decide(VIEW, BranchStanding::Draining(looking.clone()));
    drop(held);
    assert!(was_woken(&looking));

    branch.decide(VIEW, BranchStanding::Living);
    assert!(!branch.take_finished(VIEW));
    drop(start(&branch, WorkOrigin::Accepted));
    branch.note_finished(VIEW);
    branch.repeat_finish(VIEW);
    assert!(!branch.take_finished(VIEW) && !was_woken(&looking));
}

#[test]
fn a_draining_branch_is_marked_again_only_while_nothing_of_it_is_in_motion_here() {
    let branch = branch("acme", &clock_at(second(10)));
    let held = start(&branch, WorkOrigin::Generated);
    branch.decide(VIEW, BranchStanding::Draining(Arc::default()));
    branch.repeat_finish(VIEW);
    assert!(!branch.take_finished(VIEW));

    drop(held);
    assert!(branch.take_finished(VIEW));
    branch.repeat_finish(VIEW);
    assert!(
        branch.take_finished(VIEW),
        "whoever heard of it before can have been replaced"
    );

    let passing_through = branch.carry_on(WorkOrigin::Generated);
    branch.note_finished(VIEW);
    assert!(
        branch.take_finished(VIEW),
        "another node's word has the partition look, whatever this node has in motion"
    );
    drop(passing_through);
}

#[test]
fn a_branch_is_over_once_no_table_holds_it() {
    let branch = branch("acme", &clock_at(second(10)));
    branch.decide(LATER_VIEW, BranchStanding::Living);
    branch.let_go(VIEW, BranchEnd::Decided);
    assert!(
        branch.is_living(),
        "the partition the key left forgets it after the claim"
    );
    branch.let_go(LATER_VIEW, BranchEnd::Decided);
    assert!(branch.is_removed() && !branch.is_held());

    branch.decide(LATER_VIEW, BranchStanding::Living);
    assert!(
        branch.is_living(),
        "the partition that takes the key over names it after the other one forgot it here"
    );
}

#[test]
fn a_branch_drains_once_no_table_says_that_it_lives() {
    let looking = Arc::new(Notify::new());
    let branch = branch("acme", &clock_at(second(10)));
    branch.decide(LATER_VIEW, BranchStanding::Draining(looking.clone()));
    drop(start(&branch, WorkOrigin::Generated));
    assert!(
        !branch.read().draining && !was_woken(&looking),
        "the table that still says that it lives lets it go on"
    );
    branch.repeat_finish(LATER_VIEW);
    assert!(!branch.take_finished(LATER_VIEW));

    let last = start(&branch, WorkOrigin::Accepted);
    branch.let_go(VIEW, BranchEnd::Decided);
    assert!(branch.read().draining);
    assert!(branch.start(WorkOrigin::Accepted).is_none());
    drop(last);
    assert!(was_woken(&looking) && branch.take_finished(LATER_VIEW));
}

#[test]
fn every_partition_that_drains_a_branch_hears_that_it_is_finished() {
    let (looking, looking_later) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let branch = branch("acme", &clock_at(second(10)));
    let held = start(&branch, WorkOrigin::Accepted);
    branch.decide(VIEW, BranchStanding::Draining(looking.clone()));
    branch.decide(LATER_VIEW, BranchStanding::Draining(looking_later.clone()));

    drop(held);
    assert!(was_woken(&looking) && was_woken(&looking_later));
    assert!(branch.take_finished(VIEW));
    assert!(
        branch.take_finished(LATER_VIEW),
        "the first one that looks takes nothing from the other"
    );
}

#[test]
fn a_table_that_gave_the_branch_away_does_not_decide_about_it() {
    let branch = branch("acme", &clock_at(second(10)));
    branch.decide(VIEW, BranchStanding::Released);
    assert!(
        branch.is_living() && branch.is_held(),
        "the branch goes on until the partition that takes it over names it"
    );

    branch.decide(LATER_VIEW, BranchStanding::Draining(Arc::default()));
    assert!(!branch.is_living());
    branch.let_go(LATER_VIEW, BranchEnd::Decided);
    assert!(
        branch.is_removed(),
        "the partition that has the branch now ended it"
    );
}

#[test]
fn a_view_that_is_given_up_ends_only_what_no_other_table_holds() {
    let clock = clock_at(second(10));
    let given_away = branch("acme", &clock);
    given_away.decide(LATER_VIEW, BranchStanding::Released);
    given_away.withdraw(VIEW);
    assert!(
        given_away.is_living(),
        "the partition that takes the branch over is about to name it"
    );

    let known_here_alone = branch("beta", &clock);
    known_here_alone.withdraw(LATER_VIEW);
    assert!(known_here_alone.is_living());
    known_here_alone.withdraw(VIEW);
    assert!(known_here_alone.is_removed());
}

#[test]
fn a_view_begins_with_what_the_one_before_it_said() {
    let clock = clock_at(second(10));
    let replaced = branch("acme", &clock);
    replaced.succeed(VIEW, LATER_VIEW);
    assert!(replaced.follows(LATER_VIEW) && !replaced.follows(VIEW));
    replaced.let_go(LATER_VIEW, BranchEnd::Decided);
    assert!(replaced.is_removed());

    let shared = branch("beta", &clock);
    shared.share(VIEW, LATER_VIEW);
    shared.let_go(LATER_VIEW, BranchEnd::Decided);
    assert!(shared.is_living(), "the earlier epoch still holds it");
    shared.share(LATER_VIEW, ViewGeneration(3));
    assert!(
        !shared.follows(ViewGeneration(3)),
        "a view that had lost the branch says nothing about it"
    );
}

/// A unit asks how a branch ended, to say what it lost. Only a branch that lived when its
/// partition's owner was lost can be lost with it.
#[test]
fn a_branch_tells_how_it_ended() {
    let clock = clock_at(second(10));
    let ended = |name: &str, standing: BranchStanding, end: BranchEnd| {
        let branch = branch(name, &clock);
        branch.decide(VIEW, standing);
        assert_eq!(branch.end(), None, "a table holds the branch");
        branch.let_go(VIEW, end);
        branch.end()
    };
    for end in [BranchEnd::Decided, BranchEnd::Lost, BranchEnd::Unknown] {
        assert_eq!(ended("acme", BranchStanding::Living, end), Some(end));
        assert_eq!(
            ended("beta", BranchStanding::Draining(Arc::default()), end),
            Some(BranchEnd::Decided),
            "the partition was ending the branch already"
        );
        assert_eq!(
            ended("gamma", BranchStanding::Released, end),
            Some(BranchEnd::Decided),
            "another partition has the branch"
        );
    }
}

/// What the first table that lacks a branch says of its end stands. The tables after it lack the
/// branch too, and so does the view of a unit that hears of it late.
#[test]
fn the_end_of_a_branch_stands_once_it_is_told() {
    let branch = branch("acme", &clock_at(second(10)));
    branch.let_go(VIEW, BranchEnd::Lost);
    branch.let_go(VIEW, BranchEnd::Decided);
    branch.let_go(LATER_VIEW, BranchEnd::Unknown);
    branch.withdraw(VIEW);
    assert_eq!(branch.end(), Some(BranchEnd::Lost));

    branch.decide(LATER_VIEW, BranchStanding::Living);
    assert_eq!(branch.end(), None, "a table names the branch after all");
    branch.let_go(LATER_VIEW, BranchEnd::Decided);
    assert_eq!(branch.end(), Some(BranchEnd::Decided));
}

/// While the partition count changes, two tables can hold a branch. The one that ends it says how.
#[test]
fn a_table_beside_another_does_not_tell_how_the_branch_ended() {
    let branch = branch("acme", &clock_at(second(10)));
    branch.share(VIEW, LATER_VIEW);
    branch.let_go(VIEW, BranchEnd::Lost);
    assert_eq!(
        branch.end(),
        None,
        "the other partition still has the branch"
    );
    branch.let_go(LATER_VIEW, BranchEnd::Decided);
    assert_eq!(branch.end(), Some(BranchEnd::Decided));
}

/// The view of a partition can go before any table told how the branch ended, and rows can come of
/// a branch that no table has named. Nobody can tell from the count then.
#[test]
fn nobody_tells_how_a_branch_ended_that_no_table_let_go() {
    let clock = clock_at(second(10));
    let withdrawn = branch("acme", &clock);
    withdrawn.withdraw(VIEW);
    assert_eq!(withdrawn.end(), Some(BranchEnd::Unknown));

    let key = string_branch_key("tenant", "beta").assured("one string field forms a concrete key");
    let unnamed = BranchWork::unnamed(key.clone(), 7, clock.clone());
    assert_eq!(unnamed.end(), Some(BranchEnd::Unknown));
    let outlived = BranchWork::removed(key, 7, clock);
    assert_eq!(outlived.end(), Some(BranchEnd::Unknown));
}

/// A node that does not follow the partition's owner has no table that would drain the branch. It
/// hears from the owner's question that the branch takes nothing new, and that says as much.
#[test]
fn a_closed_branch_finishes_what_it_has_and_starts_nothing() {
    let looking = Arc::new(Notify::new());
    let clock = clock_at(second(10));
    let key = string_branch_key("tenant", "acme").assured("one string field forms a concrete key");
    let branch = BranchWork::unnamed(key, 7, clock);
    let held = start(&branch, WorkOrigin::Accepted);

    let read = branch.close(VIEW, &looking);
    assert!(read.draining && read.accepted);
    assert!(branch.start(WorkOrigin::Accepted).is_none());
    assert!(branch.start(WorkOrigin::Generated).is_none());
    drop(held);
    assert!(was_woken(&looking));
    assert!(
        !branch.close(VIEW, &looking).accepted,
        "the owner asks once more about a branch that drains"
    );
    assert!(
        branch.take_finished(VIEW),
        "a repeated question takes nothing from whoever looks for finished branches"
    );
    assert!(!branch.take_finished(VIEW));

    branch.let_go(VIEW, BranchEnd::Decided);
    branch.close(VIEW, &looking);
    assert!(branch.is_removed(), "a branch that is over does not drain");
}

/// The partition a key has left can have said last that the branch lives, on a node that hears of
/// it no more. That holds up nobody once the partition that has the key now decides.
#[test]
fn what_a_table_said_last_stands_until_another_one_decides() {
    let clock = clock_at(second(10));
    let given_back = branch("acme", &clock);
    given_back.outdate(VIEW);
    let replaced = branch("beta", &clock);
    replaced.succeed(VIEW, ViewGeneration(3));
    for branch in [&given_back, &replaced] {
        assert!(branch.is_living() && branch.is_held());
        branch.decide(LATER_VIEW, BranchStanding::Released);
        assert!(
            branch.is_living(),
            "a partition that gave the branch away does not decide about it"
        );
        branch.decide(LATER_VIEW, BranchStanding::Draining(Arc::default()));
        assert!(!branch.is_living());
        assert!(branch.start(WorkOrigin::Accepted).is_none());
    }

    given_back.decide(VIEW, BranchStanding::Living);
    assert!(
        given_back.is_living(),
        "a table that is kept up to date again counts like any other"
    );
}

#[test]
fn a_count_is_unused_until_it_takes_something_and_while_nobody_else_has_it() {
    let branch = branch("acme", &clock_at(second(10)));
    assert!(branch.is_unused());
    let session = branch.clone();
    assert!(!branch.is_unused());
    drop(session);
    assert!(branch.is_unused());

    drop(start(&branch, WorkOrigin::Accepted));
    assert!(
        !branch.is_unused(),
        "the partition's owner compares how much a node took between two questions"
    );
}

#[test]
fn a_branch_no_table_has_named_yet_lives_until_a_table_says_otherwise() {
    let clock = clock_at(second(10));
    let ahead =
        |tenant| BranchWork::unnamed(branch(tenant, &clock).0.key.clone(), 7, clock.clone());
    let named = ahead("acme");
    drop(start(&named, WorkOrigin::Accepted));
    named.withdraw(VIEW);
    assert!(
        named.is_living() && !named.is_held(),
        "only the partition's owner knows whether the branch exists"
    );
    named.decide(VIEW, BranchStanding::Living);
    assert!(named.is_held());

    let missing = ahead("beta");
    missing.let_go(VIEW, BranchEnd::Decided);
    assert!(missing.is_removed());
}

#[test]
fn a_clock_that_cannot_be_read_dates_the_finish_at_its_first_reading() {
    let clock = unreadable_clock();
    let branch = branch("acme", &clock);
    drop(start(&branch, WorkOrigin::Accepted));
    assert!(
        branch.read().accepted,
        "a finish without a time does not read as an idle branch"
    );

    clock.install_held(second(30));
    assert_eq!(branch.read(), at_rest(1, Some(second(30))));
    clock.install_held(second(50));
    assert_eq!(
        branch.read(),
        at_rest(1, Some(second(30))),
        "a dated finish keeps its date"
    );
}

#[test]
fn a_draining_branch_is_finished_although_the_clock_cannot_date_it() {
    let branch = branch("acme", &unreadable_clock());
    let hold = start(&branch, WorkOrigin::Accepted);
    branch.decide(VIEW, BranchStanding::Draining(Arc::default()));
    drop(hold);
    let read = branch.read();
    assert!(read.draining && !read.accepted && !read.generated);
}

#[test]
fn messages_that_travel_together_keep_one_hold_for_each_branch() {
    let clock = clock_at(second(10));
    let acme = branch("acme", &clock);
    let beta = branch("beta", &clock);
    let mut holds = BranchHolds::default();
    assert_eq!(holds.origin(), None);

    holds.add(start(&acme, WorkOrigin::Generated));
    assert_eq!(holds.origin(), Some(WorkOrigin::Generated));
    holds.add(start(&acme, WorkOrigin::Accepted));
    assert!(matches!(&holds, BranchHolds::One(hold) if hold.branch().is(&acme)));
    assert_eq!(
        holds.origin(),
        Some(WorkOrigin::Accepted),
        "an accepted message keeps the branch's TTL from counting for all of them"
    );
    let read = acme.read();
    assert!(read.accepted && !read.generated);

    let mut others = BranchHolds::default();
    others.add(start(&beta, WorkOrigin::Generated));
    others.add(start(&beta, WorkOrigin::Generated));
    holds.extend(others);
    assert_eq!(holds.iter().count(), 2);
    assert!(beta.read().generated);

    drop(holds);
    assert!(!acme.read().accepted);
    assert!(!beta.read().generated);
}

#[test]
fn branches_that_wait_for_an_answer_are_shared_by_the_messages_of_one_batch() {
    let clock = clock_at(second(10));
    let acme = start(&branch("acme", &clock), WorkOrigin::Accepted);
    let beta = start(&branch("beta", &clock), WorkOrigin::Accepted);
    let before = AwaitingBranches::new(acme.clone(), None);
    let waiting = AwaitingBranches::new(beta.clone(), Some(before.clone()));

    assert!(before.names(&acme, None));
    assert!(waiting.names(&beta, Some(&before)));
    assert!(!waiting.names(&beta, None));
    assert!(!waiting.names(&acme, Some(&before)));
    let same_branch_again = AwaitingBranches::new(acme, None);
    assert!(
        !waiting.names(&beta, Some(&same_branch_again)),
        "another batch's branches are not shared"
    );
}

#[nervix_primitives::test]
async fn a_wait_for_a_branch_ends_with_the_decision_it_waits_for() {
    let branch = branch("acme", &clock_at(second(10)));
    branch.lives().await;
    {
        let mut drains = std::pin::pin!(branch.drains());
        assert!(futures_util::poll!(&mut drains).is_pending());
        branch.decide(VIEW, BranchStanding::Draining(Arc::default()));
        assert!(futures_util::poll!(&mut drains).is_ready());
    }
    {
        let mut lives = std::pin::pin!(branch.lives());
        let mut ends = std::pin::pin!(branch.ends());
        assert!(futures_util::poll!(&mut lives).is_pending());
        assert!(futures_util::poll!(&mut ends).is_pending());
        branch.decide(VIEW, BranchStanding::Living);
        assert!(futures_util::poll!(&mut lives).is_ready());
        assert!(futures_util::poll!(&mut ends).is_pending());
    }
    branch.let_go(VIEW, BranchEnd::Decided);
    branch.ends().await;
    branch.drains().await;
}

#[nervix_primitives::test]
async fn a_wait_for_a_name_ends_with_the_first_word_of_a_table() {
    let clock = clock_at(second(10));
    let key = string_branch_key("tenant", "acme").assured("one string field forms a concrete key");
    for exists in [true, false] {
        let branch = BranchWork::unnamed(key.clone(), 7, clock.clone());
        let mut named = std::pin::pin!(branch.named());
        assert!(futures_util::poll!(&mut named).is_pending());
        if exists {
            branch.decide(VIEW, BranchStanding::Living);
        } else {
            branch.let_go(VIEW, BranchEnd::Decided);
        }
        assert!(futures_util::poll!(&mut named).is_ready());
        assert_eq!(branch.is_held(), exists);
    }
}
