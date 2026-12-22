use meticulous::ResultExt as _;
use nervix_models::DomainName;

use super::*;
use crate::runtime::test_fixtures::string_branch_key;

const VIEW: DecidingView = DecidingView(1);
const LATER_VIEW: DecidingView = DecidingView(2);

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
        !branch.take_finished() && !was_woken(&looking),
        "the branch still has the message it made of the first one"
    );

    drop(result);
    assert!(was_woken(&looking));
    assert!(branch.take_finished());
    assert!(
        !branch.take_finished(),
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
    assert!(!branch.take_finished());
    drop(start(&branch, WorkOrigin::Accepted));
    branch.note_finished();
    branch.repeat_finish();
    assert!(!branch.take_finished() && !was_woken(&looking));
}

#[test]
fn a_draining_branch_is_marked_again_only_while_nothing_of_it_is_in_motion_here() {
    let branch = branch("acme", &clock_at(second(10)));
    let held = start(&branch, WorkOrigin::Generated);
    branch.decide(VIEW, BranchStanding::Draining(Arc::default()));
    branch.repeat_finish();
    assert!(!branch.take_finished());

    drop(held);
    assert!(branch.take_finished());
    branch.repeat_finish();
    assert!(
        branch.take_finished(),
        "whoever heard of it before can have been replaced"
    );

    let passing_through = branch.carry_on(WorkOrigin::Generated);
    branch.note_finished();
    assert!(
        branch.take_finished(),
        "another node's word has the partition look, whatever this node has in motion"
    );
    drop(passing_through);
}

#[test]
fn only_the_view_that_took_the_branch_over_last_decides_about_it() {
    let branch = branch("acme", &clock_at(second(10)));
    branch.take_over(LATER_VIEW);
    branch.decide(VIEW, BranchStanding::Removed);
    assert!(
        branch.is_living(),
        "the partition the key left forgets it after the claim"
    );

    branch.succeed(VIEW, DecidingView(3));
    branch.decide(DecidingView(3), BranchStanding::Removed);
    assert!(
        branch.is_living(),
        "a view that had lost the branch hands nothing to its successor"
    );

    branch.succeed(LATER_VIEW, DecidingView(4));
    branch.decide(DecidingView(4), BranchStanding::Removed);
    assert!(branch.is_removed());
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
    branch.decide(VIEW, BranchStanding::Removed);
    branch.ends().await;
    branch.drains().await;
}
