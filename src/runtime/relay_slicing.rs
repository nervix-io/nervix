//! Delivering one relay batch to one other node, whole or in as many parts as that node takes.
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
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{RelayDelivery, RelaySliceCursor};
use nervix_models::ClusterNodeName;
use nervix_primitives::time::Instant;
use nervix_recovery::Discarded as _;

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
    /// The delivery asks for the whole batch first. A receiver that takes less at once gets the rows
    /// in parts, each of which is an ask of its own with its own position on the channel, and the
    /// rows it admitted stay admitted whatever becomes of the rest.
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
                let too_large = matches!(
                    error.current_context(),
                    RemoteDispatchError::ExceedsRelayMemory { .. }
                );
                if too_large && self.cursor.shrink() {
                    return Ok(Progress::GoesOn);
                }
                return Err(error);
            }
        };
        let body_bytes = prepared.body_bytes();
        if let Some(bounds) = self.cursor.receive_bounds()
            && u64::try_from(body_bytes).assured("the length of a body in memory fits in u64")
                > bounds.relay_batch_bytes.get()
        {
            prepared.take_back();
            self.cut()?;
            return Ok(Progress::GoesOn);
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
            AskEnd::Smaller { bounds, error } => {
                self.unused.retain(self.position);
                self.given_back = true;
                if self.cursor.total_rows() == 0 {
                    return Err(error);
                }
                self.cursor.refuse(bounds);
                // The bounds describe the encoded batch and its rows once decoded. A receiver that
                // refuses rows within both has no room for what it keeps beside them, so every
                // refusal asks for fewer.
                self.cut()?;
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
            let Some(bounds) = self.cursor.receive_bounds() else {
                return Ok(asked);
            };
            if asked.decoded_bytes() <= bounds.relay_decoded_bytes.get() {
                return Ok(asked);
            }
            self.cut()?;
        }
    }

    /// Names fewer rows from the next ask on. A single row that its receiver does not take cannot be
    /// delivered.
    fn cut(&mut self) -> Result<(), Report<RemoteDispatchError>> {
        if self.cursor.shrink() {
            return Ok(());
        }
        #[cfg(feature = "testing")]
        self.dispatcher
            .fault_injection
            .observe_capability_relay_refusal(
                self.delivery.batch.domain,
                self.delivery.node,
                self.position,
                self.cursor.total_rows(),
            );
        Err(Report::new(RemoteDispatchError::RowAboveReceiveBounds {
            target: self.delivery.node.clone(),
        }))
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
                Ok(prepared) => prepared,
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
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests exact row admission ownership")
)]
mod tests {
    use std::{net::SocketAddr, time::Duration};

    use nervix_execution::{Executor, MemoryClass, OperationLimits};
    use nervix_interconnect::{
        Envelope, PeerReceiveSettings, RelayAdmissionDecision, RelayPayloadRoute, TransportOptions,
    };
    use nervix_models::{NodeEndpoint, ParseAsType, RemoteAckOutcome, RemoteAckTiming, Unit};
    use nervix_primitives::time::timeout;
    use ubyte::ByteUnit;

    use super::*;
    use crate::{
        application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
        runtime::{
            Runtime,
            record_metadata::RecordMetadataColumns,
            relay_boundary::RelayOutboundSlot,
            remote_dispatch::RemoteAckStorage,
            test_fixtures::{
                attach_loopback_cluster, attach_loopback_cluster_over, named, test_schema,
            },
        },
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::RuntimeValue,
    };

    /// The process epoch of the receiver run that admits the fixture's rows.
    const RECEIVER_RUN: u64 = 7;

    /// Scheduler-independent hang guard for event-driven observations.
    const HANG_GUARD: Duration = Duration::from_secs(30);

    /// A receiver asks for a batch above its receive bound in parts. Encoding its rows again waits
    /// for relay memory, so the delivery gives its whole body back first: here the rows find room
    /// only where that body was. A delivery that kept it would wait for room only it could free.
    #[nervix_primitives::test]
    async fn a_delivery_in_parts_gives_its_whole_body_back_before_a_part_waits_for_memory() {
        let authority = TestCertificateAuthority::generate();
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let sending = named::<ClusterNodeName>("node-1");
        let receiving = named::<ClusterNodeName>("node-2");
        let (sender, mut outcomes) = authority
            .interconnect_at(
                "test",
                &sending,
                loopback,
                TransportOptions::default(),
                Executor::default(),
            )
            .await;
        // Four rows of 64 KiB exceed the bound together, and two of them fit it.
        let peer_receive = PeerReceiveSettings::resolve(
            Some(ByteUnit::Kibibyte(192)),
            None,
            None,
            None,
            &OperationLimits::default(),
        )
        .expect("a bound below the operation limit is valid");
        let (receiver, mut received) = authority
            .interconnect_at(
                "test",
                &receiving,
                loopback,
                TransportOptions {
                    peer_receive: Some(peer_receive),
                    ..TransportOptions::default()
                },
                Executor::default(),
            )
            .await;
        sender
            .register_outbound_target(receiving.clone(), NodeEndpoint::from(receiver.local_addr()));
        receiver.register_outbound_target(sending.clone(), NodeEndpoint::from(sender.local_addr()));
        let runtime = Runtime::default();
        attach_loopback_cluster_over(&runtime, &sending, sender).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("attached dispatcher");

        let rows = test_schema(&[("value", ParseAsType::String)])
            .batch_from_test_rows(["a", "b", "c", "d"].map(|letter| {
                [(
                    "value".to_string(),
                    RuntimeValue::String(letter.repeat(64 * 1024)),
                )]
            }))
            .expect("batch should build");
        let shared = SharedRelayBody::default();
        let mut outbound = OutboundRelayBody::new(&rows, &shared);
        let whole = outbound
            .encoded(&dispatcher)
            .await
            .expect("an idle relay budget encodes the batch");
        let whole_bytes = whole.batch_ipc.len();
        let slot = RelayOutboundSlot::new();
        let _gate = slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let timing = RemoteAckTiming::default();
        let payload = RelayPayload {
            ack_timing: timing,
            decoded_bytes: whole.decoded_bytes,
            delivery: slot.next_delivery_with_policy(timing),
            route: RelayPayloadRoute::Ingress,
            domain: named("default"),
            relay: named("orders"),
            unit: Unit::SINGLE,
            branch: None,
            batch_ipc: whole.batch_ipc,
            metadata: RecordMetadataColumns::from_nanos(vec![0; 4], vec![0; 4]).to_remote(),
            acks: vec![None; 4],
            admission: None,
        };

        // Encoding rows charges at least what their columns occupy, and a part shares the columns
        // of the whole batch. Other work leaves one byte too little for that.
        let executor = dispatcher.executor();
        let room = rows
            .batch()
            .get_array_memory_size()
            .checked_sub(1)
            .expect("the batch's columns occupy memory");
        let others = executor
            .memory(MemoryClass::Relay)
            .available_bytes()
            .checked_sub(room.arch_into())
            .expect("the relay budget holds far more than the batch");
        let others = executor
            .try_reserve(MemoryClass::Relay, others)
            .expect("the relay budget admits its own free room");

        let mut part_rows = Vec::new();
        timeout(HANG_GUARD, async {
            let sending_parts = dispatcher.dispatch_sliced_relay_payload(
                &receiving,
                payload,
                &mut outbound,
                RelayDeliveryChannel::new(&slot, None),
                dispatcher.delivery_deadline(timing),
                None,
            );
            let mut sending_parts = std::pin::pin!(sending_parts);
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    biased;
                    delivered = &mut sending_parts => {
                        return delivered.expect("the receiver admits every part");
                    }
                    Some(outcome) = outcomes.recv() => {
                        if let Envelope::Ack(resolution) = outcome.envelope {
                            runtime.handle_remote_ack_resolution(resolution);
                        }
                    }
                    Some(part) = received.recv() => {
                        let Envelope::RelayPayload(payload) = part.envelope else {
                            panic!("only the batch's parts reach the receiver's application");
                        };
                        let admission = part
                            .relay_admission
                            .expect("a relay batch arrives with its admission");
                        assert_eq!(admission.admit(), RelayAdmissionDecision::Admitted);
                        part_rows.push(payload.metadata.len());
                        let registration = payload
                            .admission
                            .expect("a relay batch carries its admission registration");
                        receiver
                            .send(
                                &part.peer_node_id,
                                Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack)),
                            )
                            .await
                            .expect("the admission outcome reaches the sender");
                    }
                }
            }
        })
        .await
        .expect("a part takes the room its whole body gave back");
        assert_eq!(part_rows, [2, 2]);

        drop(others);
        let next = OutboundRelayBody::new(&rows, &shared)
            .encoded(&dispatcher)
            .await
            .expect("the batch's next delivery encodes it again");
        assert_eq!(next.batch_ipc.len(), whole_bytes);
        receiver.shutdown(test_teardown_ceiling()).await;
        runtime.shutdown().await;
    }

    #[nervix_primitives::test]
    async fn cancelling_after_a_prefix_admission_fails_only_the_unadmitted_rows() {
        let runtime = Runtime::default();
        let local = ClusterNodeName::parse("sender").expect("node name");
        attach_loopback_cluster(&runtime, &local).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("attached dispatcher");
        let receiver = ClusterNodeName::parse("receiver").expect("node name");
        let (first, first_completion) = AckSet::root();
        let (second, second_completion) = AckSet::root();
        let (third, third_completion) = AckSet::root();
        let storage = dispatcher
            .store_pending_acks(
                &receiver,
                vec![first, second, third],
                dispatcher.delivery_deadline(nervix_models::RemoteAckTiming::default()),
                nervix_models::RemoteAckTiming::default(),
                std::future::pending(),
            )
            .await
            .expect("three rows fit");
        let RemoteAckStorage::Stored(mut delivery) = storage else {
            panic!("the uncancelled delivery stores every row");
        };
        let registrations = delivery.registrations().to_vec();
        delivery.admit_prefix(1, RECEIVER_RUN);
        delivery.admit_prefix(1, RECEIVER_RUN);
        assert_eq!(delivery.admitted_rows(), 1);
        drop(delivery);
        let admitted = registrations[0].as_ref().expect("first row registration");
        assert!(dispatcher.registry.holds_ack(admitted.ack_id));
        for registration in registrations[1..].iter().flatten() {
            assert!(!dispatcher.registry.holds_ack(registration.ack_id));
        }
        assert!(
            dispatcher
                .registry
                .resolve_ack(admitted.ack_id, AckOutcome::Ack)
        );
        assert_eq!(first_completion.wait().await, AckOutcome::Ack);
        for completion in [second_completion, third_completion] {
            assert_eq!(
                completion.wait().await,
                AckOutcome::NoAck("remote delivery ended before admission".to_string())
            );
        }
        assert_eq!(
            dispatcher.executor.snapshot().relay_memory.reserved_bytes,
            0
        );
        runtime.shutdown().await;
    }
}
