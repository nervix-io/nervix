//! Delivering one relay batch to one other node, whole or in as many parts as the two nodes take.
//!
//! Layer: data plane.
//!
//! - **Owns.** One delivery of a batch from its first ask until its receiver admitted every row or
//!   the delivery ended: which rows the next ask names, the position on the branch's channel that
//!   each ask uses, when a delivery that was held back asks again, when the next part of a batch
//!   follows the one before, and how many of the batch's leading rows the receiver admitted.
//! - **Depends on.** Prepared asks and what became of each, the cursor over the batch's rows, the
//!   channel's positions and the resend policy.
//! - **Must not know.** Models, placement decisions, connector protocols, how an ask is encoded or
//!   what becomes of rows that nobody took.
//!
//! A delivery that is held back keeps its rows and its turn on the branch's channel, which is what
//! keeps the batches of a branch in order. Everything else it holds belongs to one ask, and goes back
//! as soon as the receiver holds nothing of that ask.
//!
//! The parts of a batch follow each other as the receiver admits them. One kind of batch is different:
//! when this node could not ask for the whole batch even with all of its relay memory, the records of
//! one part and the ask for the next may not fit beside each other either. So the next part is asked
//! for once the records of the one before it returned. Until then the delivery holds no relay memory
//! and has no place in the line for it, so whatever has to pass that line before those records are
//! answered passes it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns bounded relay re-slicing")
)]

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_interconnect::RelayDelivery;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Instant,
};
use nervix_recovery::Discarded as _;
use nervix_relay_slicing::{RelayPartFit, RelaySliceCursor};

use super::{
    reconnect_backoff::AcknowledgementKeepalive,
    relay_ask::{AskedRows, OutboundBatch, PreparedAsk},
    relay_batch::RelayRecordBatch,
    relay_boundary::{RelayDeliveryChannel, UnusedRelayPosition},
    relay_send_attempts::{RelaySendAttempts, RelaySendEnd, RelaySendFailure, RelaySendStep},
    remote_ack_owner::RecordsReturn,
    remote_dispatch::{AskEnd, HeldBackEnd, RemoteDispatchError, RemoteDispatcher},
};

/// One batch, the node it goes to and the way it takes there.
#[derive(Clone, Copy)]
pub(super) struct OutboundDelivery<'a> {
    pub(super) node: &'a ClusterNodeName,
    pub(super) batch: OutboundBatch<'a>,
    /// The branch's channel to the node. The delivery has the turn on it.
    pub(super) channel: RelayDeliveryChannel<'a>,
    /// Where the delivery counts the rows the node admitted, when its sender leaves those to the
    /// node.
    pub(super) admitted: Option<&'a AdmittedRows>,
    /// The instant by which the node must have admitted the batch, whatever its asks wait for. Parts
    /// that wait for the answers to the part before them have one of their own each.
    pub(super) deadline: Instant,
}

/// How many of a batch's leading rows its receiver has admitted so far.
///
/// The delivery counts them, and the task that runs the delivery reads the count as it reports the
/// other rows alive.
#[derive(Debug, Default)]
pub(super) struct AdmittedRows(AtomicUsize);

/// The rows of a batch that its receiver has not admitted yet, while a delivery of the batch's
/// [own shares](super::relay_ask::OutboundShares::Own) takes them there.
///
/// Nothing on this node has a share of an admitted row but the record that waits for its answer. The
/// receiver reports the row alive for as long as it makes progress there. If this node spoke for it
/// too, a row that is stuck at the receiver would never reach its source's `ACK TIMEOUT`.
pub(super) struct UnadmittedRows<'a> {
    pub(super) batch: &'a RelayRecordBatch,
    pub(super) admitted: &'a AdmittedRows,
}

/// How a delivery ended.
#[derive(Debug)]
#[must_use = "the rows a delivery left have to be answered or moved on"]
pub(super) enum DeliveryEnd {
    /// The receiver admitted every row.
    Admitted,
    /// The receiver admitted the first `admitted_rows` rows and none of the others.
    Undelivered {
        admitted_rows: usize,
        /// The instant by which the next of the others had to be admitted.
        deadline: Instant,
        error: Report<RemoteDispatchError>,
    },
}

/// When a delivery asks for the next part of its batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartOrder {
    /// As soon as the receiver admitted the part before.
    OnceAdmitted,
    /// Once the receiver answered every row of the part before, whose records are gone then. This
    /// node can never ask for the whole batch, because of its own relay memory.
    OnceAnswered,
}

/// A delivery between two of its asks.
struct DeliveryUnderWay<'a> {
    dispatcher: &'a RemoteDispatcher,
    delivery: OutboundDelivery<'a>,
    cursor: RelaySliceCursor,
    /// The channel position of the next ask.
    position: RelayDelivery,
    /// Gives that position back to the channel when the delivery ends without using it.
    unused: UnusedRelayPosition<'a>,
    /// Whether an ask under that position reached the receiver, which then gave it back.
    given_back: bool,
    order: PartOrder,
    attempts: RelaySendAttempts,
}

/// Whether a delivery goes on after an ask.
enum Progress {
    GoesOn,
    Delivered,
}

impl AdmittedRows {
    fn count(&self) -> usize {
        // One task writes and reads the count, so it orders nothing else.
        self.0.load(Ordering::Relaxed)
    }

    fn are_now(&self, rows: usize) {
        self.0.store(rows, Ordering::Relaxed);
    }
}

impl AcknowledgementKeepalive for UnadmittedRows<'_> {
    fn needs_keepalive(&self) -> bool {
        self.batch.needs_keepalive()
    }

    fn keep_alive(&self) {
        for acks in &self.batch.acks[self.admitted.count()..] {
            acks.ack_alive();
        }
    }
}

impl OutboundDelivery<'_> {
    /// The error of a delivery whose channel or producer ended while it used `position`.
    pub(super) fn evicted(&self, position: RelayDelivery) -> Report<RemoteDispatchError> {
        Report::new(RemoteDispatchError::BranchEvicted {
            target: self.node.clone(),
            sequence: position.sequence,
        })
    }

    /// The error of a delivery whose admission bound passed.
    fn bound_passed(&self) -> RemoteDispatchError {
        RelaySendEnd::AdmissionBound.dispatch_error(self.node, self.batch.timing)
    }

    fn receiver_left(&self) -> RemoteDispatchError {
        RemoteDispatchError::TargetLeft {
            target: self.node.clone(),
        }
    }
}

impl RemoteDispatcher {
    /// Delivers a batch to one other node. The caller has the turn on the delivery's channel.
    ///
    /// The delivery asks for the whole batch first. A batch that is too much at once goes in parts:
    /// for the receiver, which takes, keeps and reads about so many rows, or for this node, which
    /// writes and describes them and keeps their records. Each part is an ask of its own with its
    /// own position on the channel, and the rows the receiver admitted stay admitted whatever becomes
    /// of the rest.
    pub(super) async fn deliver(&self, delivery: OutboundDelivery<'_>) -> DeliveryEnd {
        let mut under_way = DeliveryUnderWay::begin(self, delivery);
        #[cfg(feature = "testing")]
        delivery
            .channel
            .while_producer_lives(
                self.fault_injection
                    .pause_relay_before_grant_if_armed(delivery.batch.domain),
            )
            .await
            .discarded("the first ask finds a producer that ended meanwhile");
        loop {
            nervix_primitives::task::consume_budget().await;
            match under_way.ask_next().await {
                Ok(Progress::GoesOn) => {}
                Ok(Progress::Delivered) => return DeliveryEnd::Admitted,
                Err(error) => {
                    return DeliveryEnd::Undelivered {
                        admitted_rows: under_way.cursor.admitted_rows(),
                        deadline: under_way.delivery.deadline,
                        error,
                    };
                }
            }
        }
    }
}

impl<'a> DeliveryUnderWay<'a> {
    fn begin(dispatcher: &'a RemoteDispatcher, delivery: OutboundDelivery<'a>) -> Self {
        let OutboundDelivery {
            batch,
            channel,
            deadline,
            ..
        } = delivery;
        let position = channel.slot.next_delivery_with_policy(batch.timing);
        Self {
            dispatcher,
            delivery,
            cursor: RelaySliceCursor::new(batch.records.batch.batch().num_rows()),
            position,
            unused: UnusedRelayPosition::new(channel.slot, position),
            given_back: false,
            order: PartOrder::OnceAdmitted,
            attempts: RelaySendAttempts::new(deadline, batch.timing),
        }
    }

    /// Asks the receiver to take the next rows, and settles what the delivery does after that.
    async fn ask_next(&mut self) -> Result<Progress, Report<RemoteDispatchError>> {
        if self.delivery.channel.is_cancelled() {
            return Err(self.delivery.evicted(self.position));
        }
        if Instant::now() >= self.delivery.deadline {
            return Err(Report::new(self.delivery.bound_passed()));
        }
        let asked = self.select()?;
        let prepared = match self.prepare(&asked).await {
            Ok(prepared) => prepared,
            Err(error) => {
                if !error.current_context().asks_for_parts() {
                    return Err(error);
                }
                self.ask_for_fewer(error)?;
                return Ok(Progress::GoesOn);
            }
        };
        let body_bytes = prepared.body_bytes();
        let encoded =
            u64::try_from(body_bytes).assured("the length of a body in memory fits in u64");
        match self.cursor.fit_body(encoded) {
            RelayPartFit::Fits => {}
            RelayPartFit::Cut => {
                prepared.take_back();
                return Ok(Progress::GoesOn);
            }
            RelayPartFit::RowTooLarge => {
                prepared.take_back();
                return Err(Report::new(self.row_above_receive_bounds()));
            }
        }
        // Taken before the ask, because its receiver can answer every row before this node learns
        // that the receiver admitted them.
        let records = match self.order {
            PartOrder::OnceAdmitted => None,
            PartOrder::OnceAnswered => prepared.records_return(),
        };
        // The ask has the position from here on.
        self.unused.disarm();
        let end = self
            .dispatcher
            .ask_receiver(&self.delivery, self.position, prepared, &mut self.attempts)
            .await;
        match end {
            AskEnd::Admitted => {
                #[cfg(feature = "testing")]
                self.dispatcher
                    .fault_injection
                    .observe_capability_relay_admission(
                        self.delivery.batch.domain,
                        self.delivery.node,
                        asked.count(),
                        body_bytes,
                    );
                self.cursor.admit();
                if let Some(admitted) = self.delivery.admitted {
                    admitted.are_now(self.cursor.admitted_rows());
                }
                if self.cursor.admitted_rows() == self.cursor.total_rows() {
                    return Ok(Progress::Delivered);
                }
                self.next_position();
                if let PartOrder::OnceAnswered = self.order {
                    self.wait_for_answers(records).await?;
                }
                self.attempts =
                    RelaySendAttempts::new(self.delivery.deadline, self.delivery.batch.timing);
                Ok(Progress::GoesOn)
            }
            AskEnd::Smaller(refusal) => {
                self.unused.retain(self.position);
                self.given_back = true;
                self.ask_for_fewer(refusal)?;
                Ok(Progress::GoesOn)
            }
            AskEnd::HeldBack { failure, error } => {
                self.unused.retain(self.position);
                if let RelaySendFailure::Refused(_) = failure {
                    self.given_back = true;
                }
                self.wait_to_ask_again(failure, error).await?;
                Ok(Progress::GoesOn)
            }
            AskEnd::PositionEnded(error) => {
                // The receiver made this position terminal before it admitted the rows. They go on
                // under the same turn on the channel, at its next position.
                self.given_back = true;
                self.wait_to_ask_again(RelaySendFailure::Transport, error)
                    .await?;
                self.next_position();
                Ok(Progress::GoesOn)
            }
            AskEnd::ChannelUnopened(error) => {
                if self.position.sequence == 0 {
                    return Err(error);
                }
                // No run admitted the rows: none took their body without refusing it. A fresh
                // channel starts at zero, which every run opens.
                Err::<(), _>(error).discarded(
                    "the channel its receiver never opened admitted nothing, and the ask on a \
                     fresh channel supplies the outcome",
                );
                self.delivery.channel.slot.reopen_delivery_channel();
                self.next_position();
                Ok(Progress::GoesOn)
            }
            AskEnd::Unsent(error) => {
                self.unused.retain(self.position);
                Err(self.nothing_taken(error))
            }
            AskEnd::Ended(error) => Err(error),
        }
    }

    /// The rows the next ask names, as many as the receiver is known to take at once.
    fn select(&mut self) -> Result<AskedRows, Report<RemoteDispatchError>> {
        loop {
            let asked = AskedRows::of(
                &self.delivery.batch,
                self.cursor.admitted_rows(),
                self.cursor.part_rows(),
            );
            match self.cursor.fit_decoded(asked.decoded_bytes()) {
                RelayPartFit::Fits => return Ok(asked),
                RelayPartFit::Cut => {}
                RelayPartFit::RowTooLarge => {
                    return Err(Report::new(self.row_above_receive_bounds()));
                }
            }
        }
    }

    /// Names fewer rows from the next ask on, because the last one was too large as a whole, as
    /// `refusal` says. A single row has no smaller part, so it cannot be delivered.
    ///
    /// The bounds that a receiver names judge every later part before it is asked for. They describe
    /// the encoded batch and its rows once decoded. A receiver that refuses rows within both has no
    /// room for what it keeps beside them, so every refusal asks for fewer.
    fn ask_for_fewer(
        &mut self,
        refusal: Report<RemoteDispatchError>,
    ) -> Result<(), Report<RemoteDispatchError>> {
        if let RemoteDispatchError::ReceiveBounds { bounds, .. } = refusal.current_context() {
            self.cursor.refuse(*bounds);
        }
        if self.cursor.shrink() {
            if let RemoteDispatchError::ExceedsRelayMemory { .. } = refusal.current_context() {
                self.follow_answers();
            }
            return Ok(());
        }
        if self.cursor.total_rows() == 0 {
            return Err(refusal);
        }
        let row_too_large = match refusal.current_context() {
            RemoteDispatchError::ReceiveBounds { .. } => self.row_above_receive_bounds(),
            RemoteDispatchError::DescriptionLimit { target, limited_by } => {
                RemoteDispatchError::RowAboveDescriptionLimit {
                    target: target.clone(),
                    limited_by: limited_by.clone(),
                }
            }
            // What this node could not write or keep for the whole batch, it cannot for one row.
            _ => return Err(refusal),
        };
        Err(refusal.change_context(row_too_large))
    }

    /// The rest of the batch goes in parts from here on that each follow the answers to the one
    /// before, no larger than this node keeps the records of beside everything else it does.
    fn follow_answers(&mut self) {
        self.order = PartOrder::OnceAnswered;
        let rows = self.dispatcher.rows_in_a_part(self.delivery.node);
        while self.cursor.part_rows() > rows {
            if !self.cursor.shrink() {
                return;
            }
        }
    }

    /// Waits until the records of the part that the receiver admitted last returned, so the next
    /// part has their memory. `records` is `None` when nobody waits for an answer to that part.
    ///
    /// The receiver's graph decides how long that takes, so no bound of the delivery covers it, and
    /// the next part has a bound of its own from here on. The records of a receiver that left return
    /// as well. The wait ends with the channel, and the rest of the batch goes on elsewhere then.
    async fn wait_for_answers(
        &mut self,
        records: Option<RecordsReturn>,
    ) -> Result<(), Report<RemoteDispatchError>> {
        if let Some(records) = records {
            nervix_primitives::select! {
                biased;
                () = self.delivery.channel.cancelled() => {
                    return Err(self.delivery.evicted(self.position));
                }
                () = records.returned() => {}
            }
        }
        self.delivery.deadline = self
            .dispatcher
            .delivery_deadline(self.delivery.batch.timing);
        Ok(())
    }

    /// Why a delivery ends that came down to one row above what its receiver takes at once.
    fn row_above_receive_bounds(&self) -> RemoteDispatchError {
        #[cfg(feature = "testing")]
        self.dispatcher
            .fault_injection
            .observe_capability_relay_refusal(
                self.delivery.batch.domain,
                self.delivery.node,
                self.position,
                self.cursor.total_rows(),
            );
        RemoteDispatchError::RowAboveReceiveBounds {
            target: self.delivery.node.clone(),
        }
    }

    /// Prepares the ask for the rows `asked`, for as long as the delivery can go on.
    async fn prepare(&self, asked: &AskedRows) -> Result<PreparedAsk, Report<RemoteDispatchError>> {
        let OutboundDelivery {
            node,
            batch,
            channel,
            deadline,
            admitted: _,
        } = &self.delivery;
        nervix_primitives::select! {
            biased;
            () = channel.cancelled() => Err(self.delivery.evicted(self.position)),
            () = self.dispatcher.interconnect.target_left(node) => {
                Err(self.nothing_taken(Report::new(self.delivery.receiver_left())))
            }
            prepared = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::timeout_at(
                *deadline,
                self.dispatcher.prepare_ask(node, batch, asked, self.position),
            )) => match prepared {
                Ok(Ok(prepared)) => Ok(prepared),
                Ok(Err(error)) => match error.current_context() {
                    // This node's transport ended before the ask had its turn.
                    RemoteDispatchError::Send { .. } => Err(self.nothing_taken(error)),
                    _ => Err(error),
                },
                Err(_) => Err(Report::new(self.delivery.bound_passed())),
            },
        }
    }

    /// Waits before the receiver is asked again after an ask that ended with `error`. It fails when
    /// the delivery cannot go on.
    async fn wait_to_ask_again(
        &mut self,
        failure: RelaySendFailure,
        error: Report<RemoteDispatchError>,
    ) -> Result<(), Report<RemoteDispatchError>> {
        let OutboundDelivery {
            node,
            batch,
            channel,
            ..
        } = self.delivery;
        let retry_at = match self.attempts.after_failure(failure, Instant::now()) {
            RelaySendStep::RetryAt(retry_at) => retry_at,
            RelaySendStep::End(end) => {
                return Err(error.change_context(end.dispatch_error(node, batch.timing)));
            }
        };
        match self.dispatcher.hold_back(node, channel, retry_at).await {
            HeldBackEnd::AskAgain => Ok(()),
            HeldBackEnd::ReceiverLeft => {
                Err(self.nothing_taken(error.change_context(self.delivery.receiver_left())))
            }
            HeldBackEnd::ChannelEnded => {
                Err(error.change_context(RemoteDispatchError::BranchEvicted {
                    target: node.clone(),
                    sequence: self.position.sequence,
                }))
            }
        }
    }

    /// The delivery goes on at the channel's next position.
    fn next_position(&mut self) {
        self.position = self
            .delivery
            .channel
            .slot
            .next_delivery_with_policy(self.delivery.batch.timing);
        self.unused.retain(self.position);
        self.given_back = false;
    }

    /// The error of a delivery that ended with `error` while its receiver held nothing of the rows
    /// still to be admitted. An eviction says so itself, and a bound that passed ends the delivery
    /// wherever it was, so each stays the reason.
    fn nothing_taken(&self, error: Report<RemoteDispatchError>) -> Report<RemoteDispatchError> {
        if let RemoteDispatchError::BranchEvicted { .. }
        | RemoteDispatchError::AdmissionTotalTimeout { .. } = error.current_context()
        {
            return error;
        }
        let target = self.delivery.node.clone();
        let sequence = self.position.sequence;
        error.change_context(if self.given_back {
            RemoteDispatchError::Unadmitted { target, sequence }
        } else {
            RemoteDispatchError::Unreached { target, sequence }
        })
    }
}

#[cfg(test)]
#[path = "relay_slicing_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "relay_slicing_description_tests.rs"]
mod description_tests;
