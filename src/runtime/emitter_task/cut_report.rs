//! What an emitter still holds when a teardown that reports its cuts ends it.
//!
//! Layer: data plane.
//! - **Owns.** The question such a teardown asks of an emitter's task and the task's answer, the
//!   wait that lets the emitter's last attempt run to its outcome before the task's loop ends, and
//!   the count of what the emitter holds then.
//! - **Depends on.** The emitter's task loop with its buffer, its give-up, its connector's staging
//!   and its relay interaction, the count of its attempts on the wire, and the domain's shutdown.
//! - **Must not know.** Which operation tears the domain down, how its answer presents what was
//!   cut, or which emitter crate the emitter publishes through.
//!
//! Only the emitter knows how its last attempt ended. A view taken from outside while the emitter
//! runs lists a record that a returning destination then takes, so the emitter answers for itself,
//! once nothing changes any more what it holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a teardown asks an emitter's task once, and the task answers as it ends"
    )
)]

use nervix_models::{NodeRef, StopCutKind, StopCuts};
use nervix_primitives::sync::blocking::OnceLock;

use super::*;

/// What an emitter still held as a teardown ended its loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct EmitterCut {
    /// The records the emitter had neither delivered nor failed: those it buffered, gave up or
    /// staged for a commit, and those whose failure the teardown kept from its error arms.
    pub(in crate::runtime) undelivered: u64,
    /// The batches the emitter retained on `REQUIRED WAIT` for missing materialized state.
    pub(in crate::runtime) required_wait: u64,
    /// The batches the emitter had taken from its relays and not buffered yet, and those one of
    /// its error arms had not finished with.
    pub(in crate::runtime) in_hand: u64,
    /// Whether the teardown's deadline ended an attempt on the wire. Its destination may have taken
    /// records that count as undelivered here.
    pub(in crate::runtime) on_the_wire: bool,
}

impl EmitterCut {
    /// Lists in `cuts` what the teardown cut of `emitter`.
    pub(in crate::runtime) fn list(self, emitter: &NodeRef, cuts: &mut StopCuts) {
        cuts.add(
            emitter.clone(),
            StopCutKind::EmitterUndelivered,
            self.undelivered,
        );
        cuts.add(
            emitter.clone(),
            StopCutKind::RequiredWaitMessages,
            self.required_wait,
        );
        cuts.add(emitter.clone(), StopCutKind::NodeBatches, self.in_hand);
        cuts.add(
            emitter.clone(),
            StopCutKind::PublishOnTheWire,
            u64::from(self.on_the_wire),
        );
    }
}

/// How a teardown that reports its cuts learns what an emitter still held: it asks before it
/// signals the domain's shutdown, and reads the answer once the emitter's task has ended. The
/// task's handle and the task share it.
///
/// A task that was asked lets the attempt it has on the wire run to its outcome, begins nothing
/// else, and answers with what it holds then. So a record is either delivered or part of the
/// answer, and only an attempt the teardown's deadline ends leaves open which. A task nobody asked
/// ends at the shutdown wherever it is and answers nothing, and so does one that ended before its
/// loop began, which held nothing.
#[derive(Debug, Default)]
pub(in crate::runtime) struct EmitterCutReport {
    keeps_failures: AtomicBool,
    /// The rows that failed while the emitter kept its failures. Their sources were refused.
    kept_failures: AtomicU64,
    asked: AtomicBool,
    cut: OnceLock<EmitterCut>,
}

impl EmitterCutReport {
    /// Keeps every record that fails from now on from the emitter's error arms, because the
    /// teardown has listed what the rest of the graph holds: a record an arm sent on now would be
    /// cut there and be on no list. The emitter refuses it to its source and counts it instead.
    pub(in crate::runtime) fn keep_failures(&self) {
        self.keeps_failures.store(true, Ordering::Release);
    }

    pub(in crate::runtime) fn keeps_failures(&self) -> bool {
        self.keeps_failures.load(Ordering::Acquire)
    }

    /// Counts `rows` that failed while the emitter kept its failures.
    pub(in crate::runtime) fn count_kept_failures(&self, rows: u64) {
        self.kept_failures.fetch_add(rows, Ordering::AcqRel);
    }

    pub(in crate::runtime) fn kept_failures(&self) -> u64 {
        self.kept_failures.load(Ordering::Acquire)
    }

    /// Asks the task what it holds at its end. The teardown has given the task the deadline that
    /// bounds its last attempt, and signals the domain's shutdown only afterwards, so whoever sees
    /// that signal sees the question too. It kept the task's failures before it gave the deadline,
    /// so an attempt that deadline ends fails no record either.
    pub(in crate::runtime) fn ask(&self) {
        self.asked.store(true, Ordering::Release);
    }

    pub(in crate::runtime) fn is_asked(&self) -> bool {
        self.asked.load(Ordering::Acquire)
    }

    fn answer(&self, cut: EmitterCut) {
        self.cut
            .set(cut)
            .assured("the task's loop ends once, and nothing but its end answers");
    }

    /// What the emitter held as its loop ended. The reader has waited for the task to end.
    pub(in crate::runtime) fn answered(&self) -> Option<EmitterCut> {
        self.cut.get().copied()
    }
}

impl EmitterConnectorContext {
    /// Waits for the teardown that ends the emitter's loop. One that asked what the emitter still
    /// holds ends the loop once no attempt of the emitter is on the wire, and any other at once.
    ///
    /// Every attempt ends by the deadline the teardown gave the task, so this wait needs none of
    /// its own. An attempt counts as on the wire until the emitter has applied the outcome of each
    /// of its records. The wait registers with that count before it reads it, so the last attempt
    /// ending between the read and the wait still ends the wait.
    pub(super) async fn torn_down(&self, terminal_shutdown_rx: &mut watch::Receiver<bool>) {
        super::emitter_publishing::wait_for_emitter_work_cancel(terminal_shutdown_rx).await;
        if !self.cut_report.is_asked() {
            return;
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let attempts = self.confirmation_waits.observe();
            let ended = attempts.signal().notified();
            attempts.synchronize();
            if self.confirmation_waits.load(Ordering::Acquire) == 0 {
                return;
            }
            ended.await;
        }
    }
}

impl EmitterTaskLoop<'_> {
    /// Answers a teardown that asked what the emitter still holds, now that its loop has ended and
    /// nothing changes that any more. It is the work a drop would release as done: the input the
    /// emitter collected, the batches its last step had in hand, and the records its buffer, its
    /// give-up and its connector's staging hold. What a relay still queues for it is the relay's.
    ///
    /// The task ends with what it gave up and offered to no error arm, so it refuses those records
    /// to their sources here, whoever ends it. The buffer does that for its own as it is dropped.
    pub(super) fn answer_what_it_holds(&self) {
        self.state
            .give_up
            .fail_owed("emitter ended with records it gave up");
        if !self.context.cut_report.is_asked() {
            return;
        }
        let buffered = self.state.buffer.unresolved_messages();
        let given_up = self.state.give_up.unresolved_messages();
        let undelivered = buffered
            .checked_add(given_up)
            .assured("every record counted here is one this node holds in memory")
            .checked_add(self.state.connector.staged_messages())
            .assured("every record counted here is one this node holds or staged")
            .checked_add(self.context.cut_report.kept_failures())
            .assured("every record counted here is one this node held as its teardown began");
        let collected: u64 = self.interaction.collected_batches().arch_into();
        let in_hand = self
            .batch_context
            .in_hand
            .checked_add(collected)
            .assured("every batch counted here is one this node holds in memory");
        let required_wait: u64 = self.required_wait.len().arch_into();
        self.context.cut_report.answer(EmitterCut {
            undelivered,
            required_wait,
            in_hand,
            on_the_wire: self.state.attempt_cut,
        });
    }
}
