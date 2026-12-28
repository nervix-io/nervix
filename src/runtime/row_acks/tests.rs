//! A batch's rows stay counted in their branch wherever they go, and no longer than that.

use nervix_primitives::sync::Arc;

use super::*;
use crate::{
    runtime::test_fixtures::counted_branch,
    runtime_ack::{AckOutcome, AckRootTracker},
};

fn start(branch: &BranchWork, origin: WorkOrigin) -> BranchHold {
    branch
        .start(origin)
        .expect("a living branch takes input and makes output")
}

/// A row outside a batch, in motion in the branch that `hold` counts it in.
fn row(hold: BranchHold) -> AckSet {
    let mut acks = AckSet::empty();
    acks.hold(hold);
    acks
}

/// What a set holds decides how it is laid out, so every step from one layout to the next has to
/// keep the rest of the set.
#[nervix_primitives::test]
async fn a_set_keeps_its_shares_while_branches_start_and_stop_counting_it() {
    let (acme, beta) = (counted_branch("acme"), counted_branch("beta"));
    for messages in 0..3 {
        let (sets, completions): (Vec<_>, Vec<_>) = (0..messages).map(|_| AckSet::root()).unzip();
        let mut set = AckSet::merged(sets);
        set.hold(start(&acme, WorkOrigin::Generated));
        set.hold(start(&beta, WorkOrigin::Accepted));
        let copy = set.attached();
        assert_eq!(set.take_work().iter().count(), 2);
        assert!(matches!(set.work(), BranchHolds::None));
        assert_eq!(copy.origin(), WorkOrigin::Accepted);
        assert!(is_busy(&acme) && is_busy(&beta), "the copy is counted too");
        let without_an_answer = copy.detached();
        assert!(without_an_answer.is_empty());
        copy.ack_success();
        drop(copy);
        assert!(is_busy(&acme) && is_busy(&beta));
        drop(without_an_answer);
        assert!(!is_busy(&acme) && !is_busy(&beta));

        assert_eq!(set.is_empty(), messages == 0);
        set.ack_success();
        for completion in completions {
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        }
    }
}

/// Two rows of one batch that `branch` accepted.
fn batch(branch: &BranchWork) -> RowAcks {
    RowAcks::new(
        vec![AckSet::empty(); 2],
        Some(start(branch, WorkOrigin::Accepted)),
    )
}

fn is_busy(branch: &BranchWork) -> bool {
    let read = branch.read();
    read.accepted || read.generated
}

#[test]
fn rows_of_one_branch_are_counted_once_for_their_batch() {
    let acme = counted_branch("acme");
    let rows = RowAcks::from(vec![
        row(start(&acme, WorkOrigin::Generated)),
        row(start(&acme, WorkOrigin::Accepted)),
        AckSet::empty(),
    ]);
    assert!(rows.work().is_some_and(|work| work.branch().is(&acme)));
    assert!(
        rows.iter()
            .all(|row| matches!(row.work(), BranchHolds::None))
    );
    assert_eq!(rows.origin(), WorkOrigin::Accepted);
    let read = acme.read();
    assert!(
        read.accepted && !read.generated,
        "one accepted row makes the whole batch keep the branch's TTL from counting"
    );

    let copy = rows.clone();
    drop(rows);
    assert!(is_busy(&acme));
    drop(copy);
    assert!(!is_busy(&acme));
}

#[test]
fn a_row_lets_go_of_its_branch_while_a_row_of_another_branch_stays() {
    let (acme, beta) = (counted_branch("acme"), counted_branch("beta"));
    let mut rows = RowAcks::from(vec![
        row(start(&acme, WorkOrigin::Accepted)),
        row(start(&beta, WorkOrigin::Accepted)),
        row(start(&acme, WorkOrigin::Accepted)),
    ]);
    assert!(rows.work().is_none() && rows.branch().is_none());

    rows.let_go(0);
    assert!(is_busy(&acme), "the branch has another row in the batch");
    rows.let_go(2);
    assert!(!is_busy(&acme));
    assert!(is_busy(&beta));
    rows.let_go(3);
    assert_eq!(rows.len(), 3, "the other rows keep their places");
}

#[test]
fn joined_batches_keep_each_branch_counted_for_its_own_rows() {
    let (acme, beta) = (counted_branch("acme"), counted_branch("beta"));
    let same = RowAcks::concat(vec![batch(&acme), batch(&acme)]);
    assert_eq!(same.len(), 4);
    assert!(same.work().is_some_and(|work| work.branch().is(&acme)));

    let uncounted = RowAcks::from(vec![AckSet::empty()]);
    let mut mixed = RowAcks::concat(vec![same, batch(&beta), uncounted]);
    assert_eq!(mixed.len(), 7);
    assert!(mixed.work().is_none() && mixed.branch().is_none());
    for row in 0..4 {
        assert!(is_busy(&acme));
        mixed.let_go(row);
    }
    assert!(!is_busy(&acme) && is_busy(&beta));
    mixed.let_go(4);
    mixed.let_go(5);
    assert!(!is_busy(&beta));
}

#[test]
fn a_row_that_leaves_its_batch_takes_the_count_along() {
    let acme = counted_branch("acme");
    let mut rows = batch(&acme);
    let copied = rows.copy_row(0).expect("the batch has a first row");
    let taken = rows.take_row(0).expect("the batch has a first row");
    let split = rows.take_rows(&[1]);
    drop(rows);
    for left in [copied, taken] {
        assert_eq!(left.origin(), WorkOrigin::Accepted);
        assert!(matches!(left.work(), BranchHolds::One(hold) if hold.branch().is(&acme)));
    }
    assert!(is_busy(&acme), "the second row left in a batch of its own");

    let mut last = split.into_rows();
    assert_eq!(last.len(), 1);
    assert!(is_busy(&acme));
    let answers_for_it = RowAcks::from(last.clone()).merged();
    last.clear();
    assert!(
        !is_busy(&acme),
        "a copy that only answers for the rows counts them in no branch"
    );
    drop(answers_for_it);
}

#[test]
fn a_consumer_outside_the_branch_and_a_session_keep_nothing_counted() {
    let acme = counted_branch("acme");
    let rows = batch(&acme);
    let for_a_session = rows.for_readers();
    let mut detached = rows.detached();
    drop(rows);
    assert!(
        is_busy(&acme),
        "a detached processor of the branch counts for itself"
    );

    detached.leave_branch();
    assert!(!is_busy(&acme) && detached.branch().is_none());
    assert_eq!(detached.len(), 2);
    assert!(for_a_session.work().is_none());
    assert!(
        for_a_session
            .branch()
            .is_some_and(|branch| branch.is(&acme)),
        "the session still learns from the branch when its unread rows go"
    );

    let mut handed_on = batch(&acme);
    handed_on.leave_to_readers();
    assert!(!is_busy(&acme) && handed_on.are_left_to_readers());
    assert_eq!(handed_on.len(), 2);
}

/// A relay that only sessions read answers for a row once it has handed the row on. Until then the
/// row's source waits, but neither the row's branch nor the one that passed it on does.
#[test]
fn a_row_left_to_sessions_keeps_its_source_waiting_and_no_branch() {
    let (acme, beta) = (counted_branch("acme"), counted_branch("beta"));
    let tracker = Arc::new(AckRootTracker::default());
    let (source, _answer) = AckSet::tracked_root(tracker.clone());
    let mut rows = RowAcks::new(vec![source], Some(start(&acme, WorkOrigin::Accepted)));
    rows.pass_on();
    rows.count_in(start(&beta, WorkOrigin::Accepted));

    let mut left = rows.attached_for_readers();
    assert!(left.are_left_to_readers() && !rows.are_left_to_readers());
    for row in &rows {
        row.ack_success();
    }
    drop(rows);
    assert!(!is_busy(&acme) && !is_busy(&beta));
    assert_eq!(tracker.outstanding(), 1, "the source has no answer yet");

    left.return_to_branch();
    assert!(is_busy(&beta) && !is_busy(&acme));
    for row in &left {
        row.ack_success();
    }
    drop(left);
    assert!(!is_busy(&beta));
    assert_eq!(tracker.outstanding(), 0);
}

/// A relay keeps its own share of a row that every consumer has until its sessions have the row
/// too. A blocking session can take any time for that, and only the row's source waits so long.
#[test]
fn a_row_every_consumer_has_keeps_its_source_waiting_and_no_branch() {
    let (acme, beta) = (counted_branch("acme"), counted_branch("beta"));
    let tracker = Arc::new(AckRootTracker::default());
    let (source, _answer) = AckSet::tracked_root(tracker.clone());
    let mut rows = RowAcks::new(vec![source], Some(start(&acme, WorkOrigin::Accepted)));
    rows.pass_on();
    rows.count_in(start(&beta, WorkOrigin::Accepted));
    let taken = rows.attached();

    rows.leave_to_readers();
    assert!(rows.are_left_to_readers());
    assert!(
        is_busy(&acme) && is_busy(&beta),
        "the consumer that took the row keeps both branches"
    );
    for row in &taken {
        row.ack_success();
    }
    drop(taken);
    assert!(!is_busy(&acme) && !is_busy(&beta));
    assert_eq!(tracker.outstanding(), 1, "the source has no answer yet");

    for row in &rows {
        row.ack_success();
    }
    assert_eq!(tracker.outstanding(), 0);
}

/// A row that came from another node is answered to that node. The branch counts the answer like the
/// row it is about, from the moment there is one until the completion drops, which is when the other
/// node has it.
#[test]
fn an_answer_for_another_node_is_counted_until_its_completion_drops() {
    for origin in [WorkOrigin::Accepted, WorkOrigin::Generated] {
        for refused in [false, true] {
            let acme = counted_branch("acme");
            let received = start(&acme, origin);
            let (row, answer) = AckSet::answered_root(Arc::default(), Some(&received));
            drop(received);
            assert!(
                !is_busy(&acme),
                "whoever has the row counts it, and there is no answer yet"
            );

            if refused {
                row.no_ack("the consumer failed the row");
            } else {
                row.ack_success();
            }
            let read = acme.read();
            assert_eq!(read.accepted, origin == WorkOrigin::Accepted);
            assert_eq!(read.generated, origin == WorkOrigin::Generated);
            drop(row);
            assert!(is_busy(&acme), "the answer is still to be sent");
            drop(answer);
            assert!(!is_busy(&acme));
        }
    }
}

#[test]
fn an_answer_that_nobody_sends_is_counted_in_no_branch() {
    let acme = counted_branch("acme");
    let received = start(&acme, WorkOrigin::Accepted);
    let (row, answer) = AckSet::answered_root(Arc::default(), Some(&received));
    drop(received);
    drop(answer);
    row.ack_success();
    assert!(!is_busy(&acme));
}

#[test]
fn a_branch_that_passed_messages_on_is_counted_until_the_last_answer() {
    let (acme, beta) = (counted_branch("acme"), counted_branch("beta"));
    let (first, _first_answer) = AckSet::root();
    let (second, _second_answer) = AckSet::root();
    let mut rows = RowAcks::new(
        vec![first, second, AckSet::empty()],
        Some(start(&acme, WorkOrigin::Accepted)),
    );
    rows.pass_on();
    assert!(rows.work().is_none() && rows.branch().is_none());
    assert!(is_busy(&acme));

    rows.count_in(start(&beta, WorkOrigin::Accepted));
    rows.let_go(0);
    assert!(is_busy(&acme), "the second message has no answer yet");
    rows.let_go(1);
    assert!(
        !is_busy(&acme),
        "a message without an acknowledgement gets no answer to wait for"
    );
    assert!(is_busy(&beta));
}

#[test]
fn every_branch_on_the_way_waits_for_the_one_answer() {
    let branches = ["acme", "beta", "gamma"].map(counted_branch);
    let (acks, _answer) = AckSet::root();
    let mut rows = RowAcks::new(vec![acks], None);
    for branch in &branches {
        rows.pass_on();
        rows.count_in(start(branch, WorkOrigin::Accepted));
    }
    assert!(branches.iter().all(is_busy));
    drop(rows);
    assert!(!branches.iter().any(is_busy));
}

#[nervix_primitives::test]
async fn client_row_acks_carry_await_and_release_branch_holds() {
    use std::num::NonZeroU32;

    use nervix_models::{ClientProcessingFailure, ClientRowResult, ClientSubmissionOutcome};

    use crate::runtime_ack::AckOutcome;

    let tracker = Arc::new(AckRootTracker::default());
    let (root, completion) = AckSet::tracked_root(tracker.clone());
    let batch = root.attach_client_batch(NonZeroU32::new(2).expect("two rows"));
    root.ack_success();

    let (acme, beta) = (counted_branch("acme"), counted_branch("beta"));
    let mut rows = RowAcks::new(batch.row_sets(), Some(start(&acme, WorkOrigin::Accepted)));
    rows.pass_on();
    rows.count_in(start(&beta, WorkOrigin::Accepted));

    let mut reader_copy = rows.attached();
    let for_readers = rows.attached_for_readers();
    assert!(for_readers.are_left_to_readers());
    assert!(is_busy(&acme) && is_busy(&beta));

    reader_copy.leave_to_readers();
    rows[0].ack_success();
    rows[1].no_ack("rejected");
    drop(rows);
    assert!(
        !is_busy(&acme) && !is_busy(&beta),
        "reader shares keep client rows pending without keeping either branch alive"
    );
    assert_eq!(tracker.outstanding(), 1);

    for row in &reader_copy {
        row.ack_success();
    }
    for row in &for_readers {
        row.ack_success();
    }
    assert_eq!(completion.wait().await, AckOutcome::Ack);
    assert_eq!(tracker.outstanding(), 0);
    assert_eq!(
        batch.completed(),
        ClientSubmissionOutcome::from_row_results(
            [
                None,
                Some(ClientRowResult::failed(ClientProcessingFailure::Rejected)),
            ]
            .into_iter(),
        )
    );
}
