//! The saves asked of a group of checkpoint writers, and what each writer still owes.

use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
    pin::pin,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::sync::{
    Arc, Notify,
    blocking::{Mutex, MutexGuard},
    watch,
};

/// The saves asked of one group of checkpoint writers: the one writer of a relay's rows, or the
/// writers of every branch one processor unit runs.
///
/// A writer saves on its own schedule and joins the group for as long as it runs. Asking the group
/// for a save asks every writer that is in it at that moment to save what it holds, at once and
/// beside its schedule. The save is answered once each of those writers saved, however many joined
/// since. Writers answer every save asked for before they began to save, so saves asked for at the
/// same time share one write.
///
/// The group keeps how many writers owe each open save, never which, so a unit that runs a million
/// branches keeps one number for them.
#[derive(Debug, Clone)]
pub struct SaveRequests {
    shared: Arc<SaveShared>,
}

/// What the writers of one group share with whoever asks them to save.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one placement or processor unit",
        bound = "one synchronous change of the open saves; the guard never crosses a wait",
        reason = "the writers of the group and whoever asks them share its open saves"
    )
)]
struct SaveShared {
    /// The writers in the group and the open saves change together, under a lock that belongs to
    /// this one group and is never held across an await.
    state: Mutex<SaveState>,
    /// The number of the newest save whose asker waits for it, which wakes every writer.
    asked: watch::Sender<u64>,
    /// Signals that a writer answered a save or left the group while it owed one.
    answered: Notify,
}

#[derive(Debug, Default)]
struct SaveState {
    /// How many writers are in the group.
    writers: usize,
    /// The number of the newest save asked for. Saves are numbered in the order they are asked
    /// for.
    newest: u64,
    /// The saves whose askers still wait, by number: one entry for each asker.
    open: BTreeMap<u64, OpenSave>,
}

/// One save somebody waits for.
#[derive(Debug, Clone, Copy)]
struct OpenSave {
    /// How many of the writers it asked have not answered yet.
    owing: usize,
    /// How the save ended before every writer answered it, when one did not.
    broken: Option<BrokenSave>,
}

/// Why a save cannot be answered any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BrokenSave {
    Interrupted,
    Failed,
}

/// How a save asked of a group of writers ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveAnswer {
    /// Every writer the save asked saved what it held.
    Saved,
    /// A writer ended before it answered, as a writer that is replaced does. Its successor holds
    /// what it did not save.
    Interrupted,
    /// A writer could not save what it holds.
    Failed,
}

impl SaveShared {
    /// The writers and open saves of this group, locked for one short change that never crosses an
    /// await.
    fn state(&self) -> MutexGuard<'_, SaveState> {
        self.state.lock()
    }
}

impl SaveState {
    /// The number of the newest open save after `answered`, or nothing when none is open.
    fn newest_open_after(&self, answered: u64) -> Option<u64> {
        let owed = self.open.range((Excluded(answered), Unbounded));
        owed.map(|(number, _)| *number).next_back()
    }

    /// Record that one writer, which answered every save up to `answered` before, answers every
    /// open save up to `through` now.
    fn answer(&mut self, answered: u64, through: u64, broken: Option<BrokenSave>) {
        // A writer that joined after a save was asked for starts from that save's number, so every
        // save in this range counted the writer when it was asked for.
        for open in self
            .open
            .range_mut((Excluded(answered), Included(through)))
            .map(|(_, open)| open)
        {
            open.owing = open
                .owing
                .checked_sub(1)
                .assured("a save counts each writer it asked, and a writer answers it once");
            if open.broken.is_none() {
                open.broken = broken;
            }
        }
    }
}

impl SaveRequests {
    pub fn new() -> Self {
        let (asked, _) = watch::channel(0);
        Self {
            shared: Arc::new(SaveShared {
                state: Mutex::new(SaveState::default()),
                asked,
                answered: Notify::new(),
            }),
        }
    }

    /// Add a writer to the group. It owes no save that was asked for before it joined.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous change of the open saves; the guard never crosses a wait"
        )
    )]
    #[must_use = "a writer that drops its share leaves the group"]
    pub fn join(&self) -> SaveShare {
        let asked = self.shared.asked.subscribe();
        let mut state = self.shared.state();
        state.writers = state
            .writers
            .checked_add(1)
            .assured("the writers of a group are live objects, and memory holds fewer than usize");
        let answered = state.newest;
        drop(state);
        SaveShare {
            shared: self.shared.clone(),
            asked,
            answered,
        }
    }

    /// Ask every writer that is in the group now to save what it holds.
    ///
    /// The writers are woken once somebody waits for the answer, so a task that must not spend
    /// time on a large group can ask on behalf of the task that waits. Dropping the asked save
    /// withdraws it, and a writer that has not begun to save for it does not.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous change of the open saves; the guard never crosses a wait"
        )
    )]
    #[must_use = "dropping an asked save withdraws it"]
    pub fn ask(&self) -> AskedSave {
        let mut state = self.shared.state();
        let number = state
            .newest
            .checked_add(1)
            .assured("a process asks for fewer than 2^64 saves");
        state.newest = number;
        let owing = state.writers;
        state.open.insert(
            number,
            OpenSave {
                owing,
                broken: None,
            },
        );
        drop(state);
        AskedSave {
            shared: self.shared.clone(),
            number,
            writers: owing,
        }
    }
}

impl Default for SaveRequests {
    fn default() -> Self {
        Self::new()
    }
}

/// One writer's place in its group.
///
/// Dropping it leaves the group. A save the writer still owes then ends as interrupted, because
/// nothing says that what the writer held was saved. A writer that ends after a last write that
/// covers everything it held calls [`SaveShare::leave_saved`] instead.
#[derive(Debug)]
pub struct SaveShare {
    shared: Arc<SaveShared>,
    asked: watch::Receiver<u64>,
    /// The newest save this writer answered, or the newest asked for before it joined. It owes
    /// every open save after it.
    answered: u64,
}

/// The saves one writer owes at one moment. What the writer holds from then on covers them all.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "a writer answers the saves it took once it has saved"]
pub struct SaveDue {
    through: u64,
}

impl SaveShare {
    /// Wait until somebody waits for a save this writer owes. The writer then saves what it holds
    /// and answers with [`SaveShare::saved`] or [`SaveShare::failed`].
    ///
    /// Dropping the wait loses nothing: a save that is not answered is returned again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous read of the open saves; the guard never crosses a wait"
        )
    )]
    pub async fn asked(&mut self) -> SaveDue {
        loop {
            nervix_primitives::task::consume_budget().await;
            // The number is marked as seen before the open saves are read, so a save asked for in
            // between ends the wait below.
            let newest = *self.asked.borrow_and_update();
            if newest > self.answered
                && let Some(through) = self.owed_since(newest)
            {
                return SaveDue { through };
            }
            self.asked
                .changed()
                .await
                .assured("the share keeps the group, and with it the sender, alive");
        }
    }

    /// The newest open save this writer owes, once a save numbered `newest` woke it. When every
    /// save up to `newest` was withdrawn or never asked it, the writer owes none of them.
    fn owed_since(&mut self, newest: u64) -> Option<u64> {
        let owed = self.shared.state().newest_open_after(self.answered);
        if owed.is_none() {
            self.answered = newest;
        }
        owed
    }

    /// Answer `due`: what this writer held when it took the saves is saved.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous change of the open saves; the guard never crosses a wait"
        )
    )]
    pub fn saved(&mut self, due: SaveDue) {
        self.answer(due, None);
    }

    /// Answer `due`: this writer could not save what it holds.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous change of the open saves; the guard never crosses a wait"
        )
    )]
    pub fn failed(&mut self, due: SaveDue) {
        self.answer(due, Some(BrokenSave::Failed));
    }

    fn answer(&mut self, due: SaveDue, broken: Option<BrokenSave>) {
        let SaveDue { through } = due;
        self.shared.state().answer(self.answered, through, broken);
        self.answered = through;
        self.shared.answered.notify_waiters();
    }

    /// Leave the group after a last write that saved everything this writer held and will hold,
    /// which answers every save it owes.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous change of the open saves; the guard never crosses a wait"
        )
    )]
    pub fn leave_saved(mut self) {
        let mut state = self.shared.state();
        let through = state.newest;
        state.answer(self.answered, through, None);
        drop(state);
        // Dropping the share takes the writer out of the group. It owes nothing any more.
        self.answered = through;
        self.shared.answered.notify_waiters();
    }
}

impl Drop for SaveShare {
    fn drop(&mut self) {
        let mut state = self.shared.state();
        state.writers = state
            .writers
            .checked_sub(1)
            .assured("this writer was counted when it joined and leaves once");
        let owed = state.newest_open_after(self.answered);
        if let Some(through) = owed {
            state.answer(self.answered, through, Some(BrokenSave::Interrupted));
        }
        drop(state);
        if owed.is_some() {
            self.shared.answered.notify_waiters();
        }
    }
}

/// A save asked of a group of writers. Dropping it withdraws the save.
#[derive(Debug)]
pub struct AskedSave {
    shared: Arc<SaveShared>,
    number: u64,
    /// How many writers were in the group when it was asked.
    writers: usize,
}

impl AskedSave {
    /// Wake the writers and wait until each one the save asked has answered, or until one of them
    /// cannot answer any more.
    ///
    /// Each round registers for the next answer before it reads what is owed, so an answer that
    /// lands between the read and the wait wakes the wait instead of being missed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous read of the open saves; the guard never crosses a wait"
        )
    )]
    pub async fn answer(&self) -> SaveAnswer {
        self.shared.asked.send_if_modified(|newest| {
            if *newest >= self.number {
                return false;
            }
            *newest = self.number;
            true
        });
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut answered = pin!(self.shared.answered.notified());
            answered.as_mut().enable();
            let open = self.open();
            match open.broken {
                Some(BrokenSave::Interrupted) => return SaveAnswer::Interrupted,
                Some(BrokenSave::Failed) => return SaveAnswer::Failed,
                None if open.owing == 0 => return SaveAnswer::Saved,
                None => {}
            }
            answered.await;
        }
    }

    /// How many writers this save asked. A save that asked none is answered at once, and says
    /// nothing about a state whose one writer is not running.
    pub fn writers(&self) -> usize {
        self.writers
    }

    /// How many of the writers this save asked have not answered it yet.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a group of checkpoint writers shares its open saves with whoever asks for \
                      them",
            key = "one placement or processor unit",
            bound = "one synchronous read of the open saves; the guard never crosses a wait"
        )
    )]
    pub fn owing(&self) -> usize {
        self.open().owing
    }

    fn open(&self) -> OpenSave {
        *self
            .shared
            .state()
            .open
            .get(&self.number)
            .assured("a save stays open for as long as its asker holds it")
    }
}

impl Drop for AskedSave {
    fn drop(&mut self) {
        self.shared.state().open.remove(&self.number);
    }
}

#[cfg(test)]
#[path = "save_requests_tests.rs"]
mod tests;
