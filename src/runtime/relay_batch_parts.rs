//! The parts of one batch that are out at once, and when the rows after them may go.
//!
//! Layer: data plane.
//!
//! - **Owns.** What the parts of a batch in parts left to be answered by their receivers, the wait
//!   of the rows after them until no more than one part is, and the end of that wait once no row of
//!   them is answered for as long as one delivery may take.
//! - **Depends on.** The records of the deliveries that carried the parts.
//! - **Must not know.** Branches, routes, gates, relay units, what a row carries, or who answers for
//!   the rows that wait no longer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the rows of a relay batch in parts wait here for the parts before them"
    )
)]

use std::time::Duration;

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::ClusterNodeName;
use nervix_primitives::{sync::Arc, time::timeout};

use super::{
    remote_ack_owner::{RecordsReturn, RemoteDispatchRegistry},
    remote_dispatch::RemoteDispatchError,
};

/// How many parts of one batch are out at once: the two on either side of a cut. A row can need the
/// one right after it before it is answered, as the first record of a correlated pair needs the
/// second, so the part after a cut must not wait for the part before it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a cut has two sides, and a row before it can wait for the row after it"
    )
)]
pub(super) const PARTS_OUT: u64 = 2;

/// What one part of a batch left to be answered by the nodes it went to.
#[derive(Default)]
pub(super) struct SentPart {
    deliveries: Vec<UnansweredDelivery>,
}

/// One delivery of a part's rows, of which its receiver has not answered every one.
struct UnansweredDelivery {
    receiver: ClusterNodeName,
    registry: Arc<RemoteDispatchRegistry>,
    records: RecordsReturn,
}

impl SentPart {
    /// Adds the deliveries of the part's rows to `receiver` whose records `registry` stores and
    /// `returns` wait for.
    pub(super) fn add(
        &mut self,
        registry: &Arc<RemoteDispatchRegistry>,
        receiver: &ClusterNodeName,
        returns: impl IntoIterator<Item = RecordsReturn>,
    ) {
        for records in returns {
            self.deliveries.push(UnansweredDelivery {
                receiver: receiver.clone(),
                registry: registry.clone(),
                records,
            });
        }
    }

    /// Resolves once every row of the part was answered, or ended in another way, so that nothing
    /// of the part is out. A wait that was given up can be taken up again.
    async fn answered(&mut self) {
        while let Some(delivery) = self.deliveries.last_mut() {
            nervix_primitives::task::consume_budget().await;
            delivery.records.returned().await;
            self.deliveries.pop();
        }
    }

    /// How many answers the part still waits for, one for each of its rows from each receiver.
    fn answers_out(&self) -> usize {
        self.deliveries
            .iter()
            .map(|delivery| delivery.registry.records_out(&delivery.records))
            .sum()
    }
}

/// The parts of one batch that wait for answers: the one that went last, and what is left of those
/// before it.
#[derive(Default)]
pub(super) struct PartsOut {
    before: SentPart,
    last: SentPart,
}

impl PartsOut {
    /// Adds `part`, which just went.
    pub(super) fn add(&mut self, part: SentPart) {
        let before = std::mem::replace(&mut self.last, part);
        self.before.deliveries.extend(before.deliveries);
    }

    /// How many answers the parts still wait for.
    fn answers_out(&self) -> usize {
        [&self.before, &self.last]
            .into_iter()
            .map(SentPart::answers_out)
            .sum()
    }

    /// Waits until the rows after these parts may go: until at most one of the parts still waits
    /// for answers, whichever of them that is.
    ///
    /// The rows that wait hold nothing of the relay memory and have no place in the queue for it,
    /// whose head keeps back everything behind it, the answers they wait for included.
    ///
    /// They wait for as long as rows of the parts are answered, however slowly that goes. The wait
    /// fails once `bound`, the time one delivery may take, passed without a single answer. Then the
    /// rows out may well need some that lie further back than the next part, which can never reach
    /// them, and whatever follows the batch would wait behind it for good.
    pub(super) async fn until_next_may_go(
        &mut self,
        bound: Duration,
    ) -> Result<(), Report<RemoteDispatchError>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let before_waiting = self.answers_out();
            let one_answered = async {
                nervix_primitives::select! {
                    biased;
                    () = self.before.answered() => {}
                    () = self.last.answered() => {}
                }
            };
            let waited = nervix_primitives::declare_timer!(
                silence,
                "Detects that no row of the parts a relay batch has out is answered any more",
                timeout(bound, one_answered)
            )
            .await;
            if waited.is_ok() {
                return Ok(());
            }
            if self.answers_out() == before_waiting {
                let silent = self
                    .last
                    .deliveries
                    .last()
                    .verified("the wait ends at once for a part that waits for no answer");
                return Err(Report::new(RemoteDispatchError::PartsUnanswered {
                    target: silent.receiver.clone(),
                    timeout: bound,
                }));
            }
        }
    }
}

#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
#[path = "relay_batch_parts_tests.rs"]
mod tests;
