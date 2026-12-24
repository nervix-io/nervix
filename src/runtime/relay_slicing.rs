//! Delivering one relay batch to one other node, whole or in as many parts as the two nodes take.
//!
//! Layer: data plane.
//!
//! - **Owns.** One delivery of a batch from its first ask until its receiver admitted every row or
//!   the delivery ended: which rows the next ask names, the position on the branch's channel that
//!   each ask uses, when a delivery that was held back asks again, and how many of the batch's
//!   leading rows the receiver admitted.
//! - **Depends on.** Prepared asks and what became of each, the cursor over the batch's rows, the
//!   channel's positions and the resend policy.
//! - **Must not know.** Models, placement decisions, connector protocols, how an ask is encoded or
//!   what becomes of rows that nobody took.
//!
//! A delivery that is held back keeps its rows and its turn on the branch's channel, which is what
//! keeps the batches of a branch in order. Everything else it holds belongs to one ask, and goes back
//! as soon as the receiver holds nothing of that ask.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns bounded relay re-slicing")
)]

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_interconnect::RelayDelivery;
use nervix_models::ClusterNodeName;
use nervix_primitives::time::Instant;
use nervix_recovery::Discarded as _;
use nervix_relay_slicing::{RelayPartFit, RelaySliceCursor};

use super::{
    relay_ask::{AskedRows, OutboundBatch, PreparedAsk},
    relay_boundary::{RelayDeliveryChannel, UnusedRelayPosition},
    relay_send_attempts::{RelaySendAttempts, RelaySendEnd, RelaySendFailure, RelaySendStep},
    remote_dispatch::{AskEnd, HeldBackEnd, RemoteDispatchError, RemoteDispatcher},
};

/// One batch, the node it goes to and the way it takes there.
#[derive(Clone, Copy)]
pub(super) struct OutboundDelivery<'a> {
    pub(super) node: &'a ClusterNodeName,
    pub(super) batch: OutboundBatch<'a>,
    /// The branch's channel to the node. The delivery has the turn on it.
    pub(super) channel: RelayDeliveryChannel<'a>,
    /// The instant by which the node must have admitted the batch, whatever its asks wait for.
    pub(super) deadline: Instant,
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
        error: Report<RemoteDispatchError>,
    },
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
    attempts: RelaySendAttempts,
}

/// Whether a delivery goes on after an ask.
enum Progress {
    GoesOn,
    Delivered,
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
    /// writes and describes them. Each part is an ask of its own with its own position on the
    /// channel, and the rows the receiver admitted stay admitted whatever becomes of the rest.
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
                if self.cursor.admitted_rows() == self.cursor.total_rows() {
                    return Ok(Progress::Delivered);
                }
                self.next_position();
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
