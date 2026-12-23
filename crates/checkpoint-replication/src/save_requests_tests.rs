use std::time::Duration;

use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_primitives::time::timeout;

use super::{AskedSave, SaveAnswer, SaveDue, SaveRequests, SaveShare};

/// How long an async test waits for a wake-up it expects before failing instead of hanging.
const WAKE_BOUND: Duration = Duration::from_secs(10);

/// The saves `writer` owes, for a test in which some asker already waits for one.
async fn due(writer: &mut SaveShare) -> SaveDue {
    timeout(WAKE_BOUND, writer.asked())
        .await
        .assured("an asker waits for a save this writer owes")
}

/// Whether `writer` would go on waiting: nobody waits for a save it owes.
fn owes_nothing(writer: &mut SaveShare) -> bool {
    writer.asked().now_or_never().is_none()
}

/// Poll the asker once, which wakes the writers as a waiting asker does.
fn answer_so_far(asked: &AskedSave) -> Option<SaveAnswer> {
    asked.answer().now_or_never()
}

#[nervix_primitives::test]
async fn a_group_without_writers_answers_at_once() {
    let saves = SaveRequests::new();
    let asked = saves.ask();
    assert_eq!(asked.writers(), 0, "the asker can tell that nobody saved");
    assert_eq!(asked.owing(), 0);
    assert_eq!(answer_so_far(&asked), Some(SaveAnswer::Saved));
}

#[nervix_primitives::test]
async fn a_save_is_answered_once_every_writer_it_asked_saved() {
    let saves = SaveRequests::new();
    let mut alpha = saves.join();
    let mut beta = saves.join();
    assert!(owes_nothing(&mut alpha), "nobody asked for a save yet");

    let asked = saves.ask();
    assert!(
        owes_nothing(&mut alpha),
        "a save wakes its writers once somebody waits for it"
    );
    assert_eq!(answer_so_far(&asked), None);
    assert_eq!(asked.owing(), 2);

    let taken = due(&mut alpha).await;
    alpha.saved(taken);
    assert_eq!(
        answer_so_far(&asked),
        None,
        "one writer still owes the save"
    );
    assert_eq!(asked.owing(), 1);
    assert!(
        owes_nothing(&mut alpha),
        "a writer answers a save once and waits for the next"
    );

    let taken = due(&mut beta).await;
    beta.saved(taken);
    assert_eq!(answer_so_far(&asked), Some(SaveAnswer::Saved));
    assert_eq!(asked.writers(), 2, "the writers asked are counted once");
}

#[nervix_primitives::test]
async fn a_writer_that_joins_later_owes_nothing() {
    let saves = SaveRequests::new();
    let mut early = saves.join();
    let asked = saves.ask();
    assert_eq!(answer_so_far(&asked), None);
    let mut late = saves.join();
    assert!(owes_nothing(&mut late));

    let taken = due(&mut early).await;
    early.saved(taken);
    assert_eq!(answer_so_far(&asked), Some(SaveAnswer::Saved));

    let next = saves.ask();
    assert_eq!(answer_so_far(&next), None);
    assert_eq!(next.owing(), 2, "the next save asks both writers");
}

/// Two saves asked for before a writer begins share its one write. One asked for after it began
/// needs another, because the write may have begun before a change the later asker made.
#[nervix_primitives::test]
async fn saves_asked_for_before_a_write_began_share_it() {
    let saves = SaveRequests::new();
    let mut writer = saves.join();
    let first = saves.ask();
    let second = saves.ask();
    assert_eq!(answer_so_far(&first), None);
    assert_eq!(answer_so_far(&second), None);

    let taken = due(&mut writer).await;
    let during = saves.ask();
    assert_eq!(answer_so_far(&during), None);
    writer.saved(taken);
    assert_eq!(answer_so_far(&first), Some(SaveAnswer::Saved));
    assert_eq!(answer_so_far(&second), Some(SaveAnswer::Saved));
    assert_eq!(
        answer_so_far(&during),
        None,
        "a write that began before a save was asked for does not answer it"
    );

    let taken = due(&mut writer).await;
    writer.saved(taken);
    assert_eq!(answer_so_far(&during), Some(SaveAnswer::Saved));
}

#[nervix_primitives::test]
async fn a_withdrawn_save_is_owed_by_nobody() {
    let saves = SaveRequests::new();
    let mut writer = saves.join();
    let withdrawn = saves.ask();
    assert_eq!(answer_so_far(&withdrawn), None);
    drop(withdrawn);
    assert!(
        owes_nothing(&mut writer),
        "a writer does not save for an asker that is gone"
    );

    let kept = saves.ask();
    assert_eq!(answer_so_far(&kept), None);
    let taken = due(&mut writer).await;
    writer.saved(taken);
    assert_eq!(answer_so_far(&kept), Some(SaveAnswer::Saved));
}

/// Withdrawing a save while a writer saves for it leaves the writer nothing to answer, and the
/// save another asker waits for is still answered.
#[nervix_primitives::test]
async fn a_save_withdrawn_during_a_write_leaves_the_others_answered() {
    let saves = SaveRequests::new();
    let mut writer = saves.join();
    let withdrawn = saves.ask();
    let kept = saves.ask();
    assert_eq!(answer_so_far(&withdrawn), None);
    assert_eq!(answer_so_far(&kept), None);
    let taken = due(&mut writer).await;
    drop(withdrawn);
    writer.saved(taken);
    assert_eq!(answer_so_far(&kept), Some(SaveAnswer::Saved));
}

#[nervix_primitives::test]
async fn a_writer_that_ends_while_it_owes_a_save_interrupts_it() {
    let saves = SaveRequests::new();
    let ending = saves.join();
    let mut staying = saves.join();
    let asked = saves.ask();
    assert_eq!(answer_so_far(&asked), None);
    drop(ending);
    assert_eq!(answer_so_far(&asked), Some(SaveAnswer::Interrupted));
    let taken = due(&mut staying).await;
    staying.saved(taken);
    assert_eq!(
        answer_so_far(&asked),
        Some(SaveAnswer::Interrupted),
        "the writer that stays cannot answer for the one that ended"
    );
    drop(asked);

    let again = saves.ask();
    assert_eq!(answer_so_far(&again), None);
    assert_eq!(again.owing(), 1, "the writer that ended is asked no more");
    let taken = due(&mut staying).await;
    staying.saved(taken);
    assert_eq!(answer_so_far(&again), Some(SaveAnswer::Saved));
}

/// A branch that is evicted, or moves, saves its last state as it ends. That answers the save, so
/// a unit whose branches come and go still answers.
#[nervix_primitives::test]
async fn a_writer_that_ends_after_its_last_write_answers_what_it_owes() {
    let saves = SaveRequests::new();
    let ending = saves.join();
    let asked = saves.ask();
    assert_eq!(answer_so_far(&asked), None);
    ending.leave_saved();
    assert_eq!(answer_so_far(&asked), Some(SaveAnswer::Saved));
    assert_eq!(saves.ask().owing(), 0);
}

#[nervix_primitives::test]
async fn a_writer_that_cannot_save_fails_every_save_it_took() {
    let saves = SaveRequests::new();
    let mut writer = saves.join();
    let first = saves.ask();
    let second = saves.ask();
    assert_eq!(answer_so_far(&first), None);
    assert_eq!(answer_so_far(&second), None);
    let taken = due(&mut writer).await;
    writer.failed(taken);
    assert_eq!(answer_so_far(&first), Some(SaveAnswer::Failed));
    assert_eq!(answer_so_far(&second), Some(SaveAnswer::Failed));

    let later = saves.ask();
    assert_eq!(answer_so_far(&later), None, "a later save asks it again");
}

/// Each asker is woken by the answer it waits for, not only by looking again.
#[nervix_primitives::test]
async fn waiting_askers_are_woken_by_the_answer() {
    let saves = SaveRequests::new();
    let mut writer = saves.join();
    let waits = [saves.ask(), saves.ask()]
        .map(|asked| nervix_primitives::task::spawn(async move { asked.answer().await }));
    // Both saves are open already, so one write answers both, whichever asker woke the writer.
    let taken = due(&mut writer).await;
    writer.saved(taken);
    for wait in waits {
        let answer = timeout(WAKE_BOUND, wait)
            .await
            .assured("an answered save wakes its asker")
            .assured("the asker does not panic");
        assert_eq!(answer, SaveAnswer::Saved);
    }
}
