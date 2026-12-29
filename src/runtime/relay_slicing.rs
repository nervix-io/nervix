//! Ordered relay re-slicing after a definitive pre-admission refusal of a batch's size.
//!
//! Layer: data plane.
//! - **Owns.** The one encoded body a batch's destinations share, contiguous row ranges, unchanged
//!   delivery identities on refusal, admitted prefixes, and the room of the whole body each part is
//!   written into.
//! - **Depends on.** Runtime batch slicing, retained channels, remote admission ownership and the
//!   delivery's one charge.
//! - **Must not know.** Models, placement decisions or connector protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns bounded relay re-slicing")
)]

use std::ops::Range;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    AdmissionError, Charge, ChargeReturn, ChargedBytes, DataKind, Executor, Reservation,
};
use nervix_interconnect::{RelayDelivery, RelayPayload};
use nervix_models::ClusterNodeName;
use nervix_primitives::time::Instant;
use nervix_relay_slicing::{RelayPartFit, RelaySliceCursor};

use super::{
    relay_boundary::UnusedRelayPosition,
    relay_delivery_charge::{DeliveryCourse, OutboundQuestion},
    remote_dispatch::{PendingRemoteAckDelivery, RemoteDispatchError, RemoteDispatcher},
};
use crate::runtime_schema::{
    ArrowBodyError, RelayBodyWrite, RelayRoom, RuntimeRecordBatch, batch_payload_bytes,
};

/// One batch on its way to other nodes: its rows, and the one encoded body that every destination
/// taking them whole carries.
///
/// A destination's outbound slot orders the batches it receives, so the body is encoded inside the
/// first destination's slot, in that delivery's one charge, and kept for the next one. A later
/// destination keeps it only while the rest of its own charge finds room at once beside it; it gives
/// the body back before it waits, and encodes it again in its own charge. A destination that asks
/// for the batch in parts writes each part into the room the whole body held.
pub(super) struct OutboundRelayBody<'a> {
    rows: &'a RuntimeRecordBatch,
    /// Which row of the sender's batch the rows begin at.
    first_row: usize,
    held: Option<HeldRelayBody>,
}

/// The encoded body a batch holds for its destinations, and the way the body's room comes back to
/// the batch once nothing holds the body any more.
struct HeldRelayBody {
    body: EncodedRelayBody,
    room: ChargeReturn,
}

/// The encoded body of a whole batch or of one part of it, beside what its rows decode into.
#[derive(Clone)]
pub(super) struct EncodedRelayBody {
    pub(super) batch_ipc: ChargedBytes,
    pub(super) decoded_bytes: u64,
}

impl<'a> OutboundRelayBody<'a> {
    /// The body of `rows`, a whole batch.
    pub(super) fn new(rows: &'a RuntimeRecordBatch) -> Self {
        Self::of_part(rows, 0)
    }

    /// The body of `rows`, the part of a batch that begins at its row `first_row`.
    pub(super) fn of_part(rows: &'a RuntimeRecordBatch, first_row: usize) -> Self {
        Self {
            rows,
            first_row,
            held: None,
        }
    }

    /// The rows the body carries.
    pub(super) fn rows(&self) -> &'a RuntimeRecordBatch {
        self.rows
    }

    /// Which rows of the sender's batch the body carries.
    pub(super) fn range(&self) -> Range<usize> {
        let end = self
            .first_row
            .checked_add(self.rows.batch().num_rows())
            .assured("a part ends within its batch");
        self.first_row..end
    }

    /// The relay memory encoding the rows starts from, which a delivery takes for its body.
    pub(super) fn estimate(&self, executor: &Executor) -> u64 {
        self.rows.arrow_ipc_estimate(executor)
    }

    /// The most relay memory encoding the rows takes, however little of it the batch needs.
    pub(super) fn bound(&self, executor: &Executor) -> Result<u64, Report<ArrowBodyError>> {
        self.rows.arrow_ipc_bound(executor)
    }

    /// The body this holds for the rows' destinations, when one is held.
    pub(super) fn held(&self) -> Option<EncodedRelayBody> {
        self.held.as_ref().map(|held| held.body.clone())
    }

    /// Encode the rows into `room`, relay memory the delivery took for the body in its one charge,
    /// shown among the deliveries the node of `dispatcher` holds. The body keeps only its own bytes
    /// of the room.
    pub(super) async fn encode_within(
        &self,
        dispatcher: &RemoteDispatcher,
        executor: &Executor,
        room: Reservation,
    ) -> Result<RelayBodyWrite, Report<ArrowBodyError>> {
        let written = self
            .rows
            .encode_arrow_ipc_within(executor, room, RelayRoom::Exact)
            .await?;
        Ok(match written {
            RelayBodyWrite::Written { body, room } => RelayBodyWrite::Written {
                body: body.held_as(&dispatcher.held_deliveries),
                room,
            },
            short @ RelayBodyWrite::Short { .. } => short,
        })
    }

    /// Keep `batch_ipc`, the rows' encoded body, for the rows' next destination, with `room`, the
    /// way its room comes back once nothing holds it.
    pub(super) fn keep(&mut self, batch_ipc: ChargedBytes, room: ChargeReturn) {
        self.held = Some(HeldRelayBody {
            body: EncodedRelayBody {
                batch_ipc,
                decoded_bytes: batch_payload_bytes(self.rows.batch()),
            },
            room,
        });
    }

    /// Give back the encoded body the batch's next destination would have shared: its room goes
    /// back to its class once nothing holds it any more.
    pub(super) fn give_back(&mut self) {
        self.held = None;
    }

    /// Give back the encoded body and keep its whole charge instead, as the room the batch's parts
    /// are written into, once nothing holds the body any more. `sent`, the body a delivery's
    /// payload carried, is dropped first, with the handle this holds, so the room comes back as
    /// soon as no send holds the body either. A part of the rows encodes into no more bytes than
    /// all of them, since the writer truncates every buffer to the rows it writes, so every part
    /// fits that room. `None` when this holds no body, which a delivery that sent one always does.
    fn give_back_for_room(&mut self, sent: ChargedBytes) -> Option<ChargeReturn> {
        drop(sent);
        let HeldRelayBody { body, room } = self.held.take()?;
        drop(body);
        Some(room)
    }
}

impl RemoteDispatcher {
    /// The ordinary path sends the original shared body once. A batch goes in parts when its
    /// receiver asks for less at once, or when describing all of its rows takes more than this node
    /// or the receiver allows in one message. Such a refusal creates no receiver attempt, so its
    /// sequence can carry a smaller prefix; accepted prefixes keep their ACKs. The delivery writes
    /// each part into the room the whole body held, and each part's question into the room of the
    /// whole one, so no part waits for memory while the delivery holds its records.
    pub(super) async fn dispatch_sliced_relay_payload(
        &self,
        course: DeliveryCourse<'_>,
        mut payload: RelayPayload,
        outbound: &mut OutboundRelayBody<'_>,
        question: &mut OutboundQuestion,
        mut acknowledgements: Option<&mut PendingRemoteAckDelivery>,
    ) -> Result<(), Report<RemoteDispatchError>> {
        let DeliveryCourse {
            node,
            channel,
            deadline,
            ..
        } = course;
        let batch = outbound.rows;
        let mut unused_position = UnusedRelayPosition::new(channel.slot, payload.delivery);
        #[cfg(feature = "testing")]
        let _ = channel
            .while_producer_lives(
                self.fault_injection
                    .pause_relay_before_grant_if_armed(&payload.domain),
            )
            .await;
        if channel.producer_ended() {
            return Err(producer_evicted(node, payload.delivery.sequence));
        }
        unused_position.disarm();
        match self
            .dispatch_admitted_relay_payload(node, &mut payload, question, channel, deadline)
            .await
        {
            Ok(admitted) => {
                #[cfg(feature = "testing")]
                self.fault_injection.observe_capability_relay_admission(
                    &payload.domain,
                    node,
                    batch.batch().num_rows(),
                    payload.batch_ipc.len(),
                );
                if let Some(owner) = acknowledgements {
                    owner.admit(admitted.receiver_run);
                }
                Ok(())
            }
            Err(error) => {
                let mut cursor = RelaySliceCursor::new(batch.batch().num_rows());
                let mut delivery = payload.delivery;
                if error.current_context().asks_for_parts() {
                    unused_position.retain(delivery);
                }
                if cursor.total_rows() == 0 {
                    return Err(error);
                }
                take_size_refusal(&mut cursor, error)?;
                let RelayPayload {
                    ack_timing,
                    route,
                    domain,
                    relay,
                    unit,
                    branch,
                    key,
                    batch_ipc,
                    metadata,
                    acks,
                    ..
                } = payload;
                let mut part_room = outbound.give_back_for_room(batch_ipc).ok_or_else(|| {
                    Report::new(RemoteDispatchError::Send {
                        target: node.clone(),
                    })
                })?;
                while cursor.admitted_rows() < cursor.total_rows() {
                    nervix_primitives::task::consume_budget().await;
                    if channel.producer_ended() {
                        return Err(producer_evicted(node, delivery.sequence));
                    }
                    if Instant::now() >= deadline {
                        return Err(Report::new(RemoteDispatchError::AdmissionTotalTimeout {
                            target: node.clone(),
                            timeout: ack_timing.remote_relay_total_timeout,
                        }));
                    }
                    let encoding = self
                        .encode_relay_part(course, batch, &mut cursor, part_room, delivery)
                        .await;
                    let EncodedPart { body, room } = match encoding {
                        Ok(part) => part,
                        Err(error) => {
                            #[cfg(feature = "testing")]
                            if let RemoteDispatchError::RowAboveReceiveBounds { .. } =
                                error.current_context()
                            {
                                self.fault_injection.observe_capability_relay_refusal(
                                    &domain,
                                    node,
                                    delivery,
                                    batch.batch().num_rows(),
                                );
                            }
                            return Err(error);
                        }
                    };
                    part_room = room;
                    let Some(encoded) = body else {
                        continue;
                    };
                    let end = cursor
                        .admitted_rows()
                        .checked_add(cursor.part_rows())
                        .assured("the selected range fits the batch");
                    let mut part = RelayPayload {
                        ack_timing,
                        delivery,
                        decoded_bytes: encoded.decoded_bytes,
                        route: route
                            .at_offset(cursor.admitted_rows().arch_into())
                            .verified("the original relay position covers the whole batch"),
                        domain: domain.clone(),
                        relay: relay.clone(),
                        unit,
                        branch,
                        key: key.clone(),
                        batch_ipc: encoded.batch_ipc,
                        metadata: metadata[cursor.admitted_rows()..end].to_vec(),
                        acks: acks[cursor.admitted_rows()..end].to_vec(),
                        admission: None,
                    };
                    unused_position.disarm();
                    let dispatched = self
                        .dispatch_admitted_relay_payload(
                            node, &mut part, question, channel, deadline,
                        )
                        .await;
                    #[cfg(feature = "testing")]
                    let part_bytes = part.batch_ipc.len();
                    let part_delivery = part.delivery;
                    // The part's room comes back once no send holds the part, when a next part
                    // needs it.
                    drop(part);
                    match dispatched {
                        Ok(admitted) => {
                            #[cfg(feature = "testing")]
                            self.fault_injection.observe_capability_relay_admission(
                                &domain,
                                node,
                                cursor.part_rows(),
                                part_bytes,
                            );
                            cursor.admit();
                            if let Some(owner) = acknowledgements.as_mut() {
                                owner.admit_prefix(cursor.admitted_rows(), admitted.receiver_run);
                            }
                            if cursor.admitted_rows() < cursor.total_rows() {
                                delivery = channel.slot.next_delivery_with_policy(ack_timing);
                                unused_position.retain(delivery);
                            }
                        }
                        Err(error) => {
                            if error.current_context().asks_for_parts() {
                                delivery = part_delivery;
                                unused_position.retain(delivery);
                            }
                            take_size_refusal(&mut cursor, error)?;
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// The part `cursor` selects, encoded into the room of the whole body, which comes back with
    /// it. The part has no body when it was above the bounds its receiver named and `cursor` now
    /// selects a shorter one.
    async fn encode_relay_part(
        &self,
        course: DeliveryCourse<'_>,
        batch: &RuntimeRecordBatch,
        cursor: &mut RelaySliceCursor,
        part_room: ChargeReturn,
        delivery: RelayDelivery,
    ) -> Result<EncodedPart, Report<RemoteDispatchError>> {
        let node = course.node;
        let selected = batch
            .slice(cursor.admitted_rows(), cursor.part_rows())
            .change_context(RemoteDispatchError::Send {
                target: node.clone(),
            })?;
        let decoded_bytes = batch_payload_bytes(selected.batch());
        match cursor.fit_decoded(decoded_bytes) {
            RelayPartFit::Fits => {}
            RelayPartFit::Cut => {
                return Ok(EncodedPart {
                    body: None,
                    room: part_room,
                });
            }
            RelayPartFit::RowTooLarge => return Err(row_above_receive_bounds(node)),
        }
        // A part writes into the room of the whole body, which it always fits, once the body
        // written there last is let go of, so it never waits for memory others can take while the
        // delivery holds its records.
        let room = course
            .room_back(part_room.returned(), delivery.sequence)
            .await?;
        let encoding =
            selected.encode_arrow_ipc_within(course.channel.executor(), room, RelayRoom::Whole);
        let written = course
            .channel
            .while_producer_lives(encoding)
            .await
            .ok_or_else(|| producer_evicted(node, delivery.sequence))?
            .change_context(RemoteDispatchError::Send {
                target: node.clone(),
            })?;
        let (batch_ipc, room) = match written {
            RelayBodyWrite::Written { body, room } => (body.held_as(&self.held_deliveries), room),
            RelayBodyWrite::Short { needed } => {
                // A part encodes into no more than the whole body, so this is a part the writer
                // laid out larger than its batch, which transfer work had no room for at once.
                let exhausted = AdmissionError::BudgetExhausted {
                    class: Charge::Data(DataKind::Transfer).as_str(),
                    requested: needed,
                };
                return Err(
                    Report::new(exhausted).change_context(RemoteDispatchError::Send {
                        target: node.clone(),
                    }),
                );
            }
        };
        let body_bytes = u64::try_from(batch_ipc.len()).assured("body length fits u64");
        match cursor.fit_body(body_bytes) {
            RelayPartFit::Fits => Ok(EncodedPart {
                body: Some(EncodedRelayBody {
                    batch_ipc,
                    decoded_bytes,
                }),
                room,
            }),
            RelayPartFit::Cut => {
                drop(batch_ipc);
                Ok(EncodedPart { body: None, room })
            }
            RelayPartFit::RowTooLarge => Err(row_above_receive_bounds(node)),
        }
    }
}

/// One part of a batch, encoded into the room of the whole body, and that room, which comes back
/// once nothing holds the part.
struct EncodedPart {
    /// The part's body, `None` when the part was above its receiver's bounds and a shorter part
    /// follows.
    body: Option<EncodedRelayBody>,
    room: ChargeReturn,
}

/// Takes what `refusal` asks of the part `cursor` selects, or ends the delivery with it when a
/// smaller part would not help.
///
/// The bounds a receiver names judge every later part before it is sent. A description that was too
/// long names none, so the part is cut at once, and a single row that was refused has no smaller
/// part.
fn take_size_refusal(
    cursor: &mut RelaySliceCursor,
    refusal: Report<RemoteDispatchError>,
) -> Result<(), Report<RemoteDispatchError>> {
    let row_too_large = match refusal.current_context() {
        RemoteDispatchError::ReceiveBounds { bounds, .. } => {
            cursor.refuse(*bounds);
            return Ok(());
        }
        RemoteDispatchError::DescriptionLimit { target, limited_by } => {
            RemoteDispatchError::RowAboveDescriptionLimit {
                target: target.clone(),
                limited_by: limited_by.clone(),
            }
        }
        _ => return Err(refusal),
    };
    if cursor.shrink() {
        return Ok(());
    }
    Err(refusal.change_context(row_too_large))
}

fn row_above_receive_bounds(node: &ClusterNodeName) -> Report<RemoteDispatchError> {
    Report::new(RemoteDispatchError::RowAboveReceiveBounds {
        target: node.clone(),
    })
}

fn producer_evicted(node: &ClusterNodeName, sequence: u64) -> Report<RemoteDispatchError> {
    Report::new(RemoteDispatchError::BranchEvicted {
        target: node.clone(),
        sequence,
    })
}

#[cfg(test)]
#[path = "relay_slicing_description_tests.rs"]
mod description_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests exact row admission ownership")
)]
mod tests {
    use std::net::SocketAddr;

    use nervix_execution::{DataKind, Executor, OperationLimits};
    use nervix_interconnect::{
        Envelope, PeerReceiveSettings, RelayAdmissionDecision, TransportOptions,
    };
    use nervix_models::{NodeEndpoint, ParseAsType, RemoteAckOutcome};
    use nervix_primitives::time::timeout;
    use ubyte::ByteUnit;

    use super::*;
    use crate::{
        application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
        runtime::{
            Runtime,
            relay_boundary::RelayOutboundSlot,
            relay_delivery_charge::{
                PreparedDelivery,
                tests::{HANG_GUARD, course, prepare},
            },
            test_fixtures::{
                attach_loopback_cluster, attach_loopback_cluster_over, named, test_schema,
            },
        },
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::RuntimeValue,
    };

    /// The process epoch of the receiver run that admits the fixture's rows.
    const RECEIVER_RUN: u64 = 7;

    /// A receiver asks for a batch above its receive bound in parts. Each part is written into the
    /// room the whole body held, so the parts reach the receiver while other work holds every byte
    /// of the relay class the delivery does not hold, and the batch's next destination encodes it
    /// again once room returns.
    #[nervix_primitives::test]
    async fn a_delivery_in_parts_writes_every_part_into_the_room_of_its_whole_body() {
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
        let slot = RelayOutboundSlot::new();
        let _gate = slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let parts_course = course(&dispatcher, &receiving, &slot);
        let mut outbound = OutboundRelayBody::new(&rows);
        let PreparedDelivery {
            payload,
            mut question,
            ..
        } = prepare(&dispatcher, parts_course, &mut outbound, None).await;
        let whole_bytes = payload.batch_ipc.len();

        // Other work takes every byte transfer work has left.
        let executor = dispatcher.executor();
        let available = executor
            .data_limits()
            .ceiling(DataKind::Transfer)
            .expect("Data and Transfer Extra fit u64")
            .saturating_sub(executor.data_memory().total_bytes);
        let others = executor
            .try_reserve(DataKind::Transfer, available)
            .expect("transfer work admits its own free room");

        let mut part_rows = Vec::new();
        timeout(HANG_GUARD, async {
            let sending_parts = dispatcher.dispatch_sliced_relay_payload(
                parts_course,
                payload,
                &mut outbound,
                &mut question,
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
        .expect("every part fits the room its whole body held");
        assert_eq!(part_rows, [2, 2]);
        assert!(
            outbound.held().is_none(),
            "a batch sent in parts keeps no body for its next destination"
        );

        drop(question);
        drop(others);
        let next_slot = RelayOutboundSlot::new();
        let _next_gate = next_slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let next = prepare(
            &dispatcher,
            course(&dispatcher, &receiving, &next_slot),
            &mut outbound,
            None,
        )
        .await;
        assert_eq!(next.payload.batch_ipc.len(), whole_bytes);
        drop(next);
        receiver.shutdown(test_teardown_ceiling()).await;
        runtime.shutdown().await;
    }

    /// A delivery whose receiver admitted a prefix of its rows before the delivery ended keeps the
    /// records of the admitted rows for their outcome, and fails only the rows no receiver admitted.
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
        let rows = test_schema(&[("value", ParseAsType::String)])
            .batch_from_test_rows(["a", "b", "c"].map(|letter| {
                [(
                    "value".to_string(),
                    RuntimeValue::String(letter.to_string()),
                )]
            }))
            .expect("batch should build");
        let (first, first_completion) = AckSet::root();
        let (second, second_completion) = AckSet::root();
        let (third, third_completion) = AckSet::root();
        let slot = RelayOutboundSlot::new();
        let _gate = slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let mut outbound = OutboundRelayBody::new(&rows);
        let prepared = prepare(
            &dispatcher,
            course(&dispatcher, &receiver, &slot),
            &mut outbound,
            Some(vec![first, second, third]),
        )
        .await;
        let mut delivery = prepared
            .records
            .expect("a delivery that reports acknowledgements stores their records");
        drop(prepared.payload);
        drop(prepared.question);
        drop(outbound);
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
        assert_eq!(dispatcher.executor.snapshot().data.total_bytes, 0);
        runtime.shutdown().await;
    }
}
