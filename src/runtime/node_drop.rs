//! What a drop does to the work a running node's task has in hand.
//!
//! Layer: data plane.
//! - **Owns.** Ending the waits of that work at the drop, releasing as done the rows a wait it ended
//!   still held, and counting them for the drop's report.
//! - **Depends on.** The token the drop cancels, relay batches and interactions, the errors a plan
//!   recorded for single rows, and the acknowledgement tree.
//! - **Must not know.** Which kind of node runs the work, how a drop reaches its task, or how a
//!   report presents what was released.
//!
//! The work in hand is the rows a task took from a relay and has neither handed on nor left in a
//! buffer the drop releases on its own. A step answers none of the rows it holds before its wait
//! ends, so a wait the drop ends leaves the step with exactly the rows still unanswered, and every
//! row is answered once.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a node's task reads the token that ends its waits for every batch it runs"
    )
)]

use std::{future::Future, pin::Pin};

use nervix_models::DiscardedWorkKind;

use super::{entity_drop::DiscardedWorkCounts, *};

/// A running node's side of the drop that destroys it, for the rows its task has in hand.
///
/// The drop cancels `requested`, the token every wait of the task's work ends at: a wait for a
/// worker, a data-path permit or memory, for room in a relay or an entry point, or for required
/// materialized state. The step whose wait it ended releases what it still holds as done here, and
/// the task answers the drop with what was `released` once its work has stopped.
pub(super) struct NodeDrop {
    requested: CancellationToken,
    /// What the drop's report calls the rows the node releases.
    kind: DiscardedWorkKind,
    released: DiscardedWorkCounts,
}

impl NodeDrop {
    /// The side of the drop that cancels `requested`, whose report calls the released rows `kind`.
    pub(super) fn new(requested: CancellationToken, kind: DiscardedWorkKind) -> Self {
        Self {
            requested,
            kind,
            released: DiscardedWorkCounts::default(),
        }
    }

    /// The token every wait of the task's work ends at.
    pub(super) fn requested(&self) -> &CancellationToken {
        &self.requested
    }

    pub(super) fn is_requested(&self) -> bool {
        self.requested.is_cancelled()
    }

    /// Runs `work` to its end, unless the drop is requested first: then the work is dropped where
    /// it waits, and nothing is answered. Work that ends in the poll that sees the drop keeps its
    /// outcome, so a step that already took effect is never released again. Work that had not begun
    /// when the drop was requested never begins.
    ///
    /// The caller pins the work where it keeps it, in a block that ends with the cut, and the cut
    /// borrows it: `run_until_cancelled` takes its work by value, and an `async fn` keeps a future
    /// handed to it twice, as its argument and inside the future it awaits.
    pub(super) async fn cut<F: Future>(&self, work: Pin<&mut F>) -> Option<F::Output> {
        self.requested.run_until_cancelled(work).await
    }

    /// Releases every share of `batch` as done and counts its rows.
    pub(super) fn release_batch(&mut self, batch: RelayRecordBatch) {
        self.released.release_batch(self.kind, batch);
    }

    /// Releases `shares` as done, each the share of one message, and counts each message once.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies iteration over the acknowledgement sets its dropped \
                      step still holds"
        )
    )]
    pub(super) fn release_shares<'a>(&mut self, shares: impl IntoIterator<Item = &'a AckSet>) {
        let mut messages: u64 = 0;
        for share in shares {
            share.ack_success();
            messages = messages
                .checked_add(1)
                .assured("the messages one node holds in hand are fewer than u64::MAX");
        }
        self.count_released(messages);
    }

    /// Counts `messages` whose shares their own owner released as done.
    pub(super) fn count_released(&mut self, messages: u64) {
        self.released.add(self.kind, messages);
    }

    /// Releases as done the rows of `errors`, rejected rows whose errors no arm was offered yet.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies iteration over the row errors its plan recorded"
        )
    )]
    pub(super) fn release_planned_errors(
        &mut self,
        errors: impl IntoIterator<Item = PlannedMessageError>,
    ) {
        for error in errors {
            self.release_shares([&error.message.acks]);
        }
    }

    /// Releases as done every batch `interaction` took from its relays and has not handed on.
    pub(super) fn release_held_input<C: RelayInteractionCommand>(
        &mut self,
        interaction: &mut RelayInteraction<C>,
    ) {
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a drop ends a node's relay interaction once and releases held input",
            interaction.release_held_input_as_done(self.kind, &mut self.released)
        );
    }

    /// What the drop released as done, which the node's task answers it with.
    pub(super) fn take_released(&mut self) -> DiscardedWorkCounts {
        std::mem::take(&mut self.released)
    }

    /// What the drop has released as done so far.
    #[cfg(test)]
    pub(super) fn released(&self) -> &DiscardedWorkCounts {
        &self.released
    }
}
