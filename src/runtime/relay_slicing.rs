//! Ordered relay re-slicing after a definitive pre-admission refusal of a batch's size.
//!
//! Layer: data plane.
//! - **Owns.** The one encoded body a batch's destinations share, contiguous row ranges, unchanged
//!   delivery identities on refusal and admitted prefixes.
//! - **Depends on.** Runtime batch slicing, retained channels and remote admission ownership.
//! - **Must not know.** Models, placement decisions or connector protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns bounded relay re-slicing")
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::ChargedBytes;
use nervix_interconnect::{RelayDelivery, RelayPayload};
use nervix_models::ClusterNodeName;
use nervix_primitives::time::Instant;
use nervix_relay_slicing::{RelayPartFit, RelaySliceCursor};

use super::{
    relay_boundary::{RelayDeliveryChannel, UnusedRelayPosition},
    remote_dispatch::{PendingRemoteAckDelivery, RemoteDispatchError, RemoteDispatcher},
};
use crate::runtime_schema::{ArrowBodyError, RuntimeRecordBatch, batch_payload_bytes};

/// One batch on its way to other nodes: its rows, and the one encoded body that every destination
/// taking them whole carries.
///
/// A destination's outbound slot orders the batches it receives, so the body is encoded inside the
/// first destination's slot and kept for the next one. A destination that asks for the batch in
/// parts gives the body back first: a part waits for relay memory of its own, and deliveries that
/// kept whole bodies through that wait could keep the memory from one another for good. The next
/// destination encodes the body again.
pub(super) struct OutboundRelayBody<'a> {
    rows: &'a RuntimeRecordBatch,
    encoded: Option<EncodedRelayBody>,
}

/// The encoded body of a whole batch or of one part of it, beside what its rows decode into.
#[derive(Clone)]
pub(super) struct EncodedRelayBody {
    pub(super) batch_ipc: ChargedBytes,
    pub(super) decoded_bytes: u64,
}

impl<'a> OutboundRelayBody<'a> {
    pub(super) fn new(rows: &'a RuntimeRecordBatch) -> Self {
        Self {
            rows,
            encoded: None,
        }
    }

    /// The batch's one encoded body, which the node of `dispatcher` shows among the deliveries it
    /// holds.
    ///
    /// A relay delivery answers no waiting caller, so a full memory class or a held permit holds
    /// the encoding back rather than failing the delivery.
    pub(super) async fn encoded(
        &mut self,
        dispatcher: &RemoteDispatcher,
    ) -> Result<EncodedRelayBody, Report<ArrowBodyError>> {
        if let Some(encoded) = &self.encoded {
            return Ok(encoded.clone());
        }
        let batch_ipc = self.rows.encode_arrow_ipc(dispatcher.executor()).await?;
        let encoded = EncodedRelayBody {
            batch_ipc: batch_ipc.held_as(&dispatcher.held_deliveries),
            decoded_bytes: batch_payload_bytes(self.rows.batch()),
        };
        self.encoded = Some(encoded.clone());
        Ok(encoded)
    }

    /// Give back the encoded body the batch's next destination would have shared.
    fn give_back(&mut self) {
        self.encoded = None;
    }
}

impl RemoteDispatcher {
    /// The ordinary path sends the original shared body once. A batch goes in parts when its
    /// receiver asks for less at once, or when describing all of its rows takes more than this node
    /// or the receiver allows in one message. Such a refusal creates no receiver attempt, so its
    /// sequence can carry a smaller prefix; accepted prefixes keep their ACKs. The delivery holds no
    /// whole body once it goes in parts.
    pub(super) async fn dispatch_sliced_relay_payload(
        &self,
        node: &ClusterNodeName,
        mut payload: RelayPayload,
        outbound: &mut OutboundRelayBody<'_>,
        channel: RelayDeliveryChannel<'_>,
        deadline: Instant,
        mut acknowledgements: Option<&mut PendingRemoteAckDelivery>,
    ) -> Result<(), Report<RemoteDispatchError>> {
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
            .dispatch_admitted_relay_payload(node, &mut payload, channel, deadline)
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
                drop(payload.batch_ipc);
                outbound.give_back();
                while cursor.admitted_rows() < cursor.total_rows() {
                    nervix_primitives::task::consume_budget().await;
                    if channel.producer_ended() {
                        return Err(producer_evicted(node, delivery.sequence));
                    }
                    if Instant::now() >= deadline {
                        return Err(Report::new(RemoteDispatchError::AdmissionTotalTimeout {
                            target: node.clone(),
                            timeout: payload.ack_timing.remote_relay_total_timeout,
                        }));
                    }
                    let encoding =
                        self.encode_relay_part(node, batch, &mut cursor, channel, delivery);
                    let encoded = match encoding.await {
                        Ok(Some(encoded)) => encoded,
                        Ok(None) => continue,
                        Err(error) => {
                            #[cfg(feature = "testing")]
                            if let RemoteDispatchError::RowAboveReceiveBounds { .. } =
                                error.current_context()
                            {
                                self.fault_injection.observe_capability_relay_refusal(
                                    &payload.domain,
                                    node,
                                    delivery,
                                    batch.batch().num_rows(),
                                );
                            }
                            return Err(error);
                        }
                    };
                    let end = cursor
                        .admitted_rows()
                        .checked_add(cursor.part_rows())
                        .assured("the selected range fits the batch");
                    let mut part = RelayPayload {
                        ack_timing: payload.ack_timing,
                        delivery,
                        decoded_bytes: encoded.decoded_bytes,
                        route: payload
                            .route
                            .at_offset(cursor.admitted_rows().arch_into())
                            .verified("the original relay position covers the whole batch"),
                        domain: payload.domain.clone(),
                        relay: payload.relay.clone(),
                        unit: payload.unit,
                        branch: payload.branch,
                        key: payload.key.clone(),
                        batch_ipc: encoded.batch_ipc,
                        metadata: payload.metadata[cursor.admitted_rows()..end].to_vec(),
                        acks: payload.acks[cursor.admitted_rows()..end].to_vec(),
                        admission: None,
                    };
                    unused_position.disarm();
                    match self
                        .dispatch_admitted_relay_payload(node, &mut part, channel, deadline)
                        .await
                    {
                        Ok(admitted) => {
                            #[cfg(feature = "testing")]
                            self.fault_injection.observe_capability_relay_admission(
                                &payload.domain,
                                node,
                                cursor.part_rows(),
                                part.batch_ipc.len(),
                            );
                            cursor.admit();
                            if let Some(owner) = acknowledgements.as_mut() {
                                owner.admit_prefix(cursor.admitted_rows(), admitted.receiver_run);
                            }
                            if cursor.admitted_rows() < cursor.total_rows() {
                                delivery =
                                    channel.slot.next_delivery_with_policy(payload.ack_timing);
                                unused_position.retain(delivery);
                            }
                        }
                        Err(error) => {
                            if error.current_context().asks_for_parts() {
                                delivery = part.delivery;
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

    /// The part `cursor` selects, encoded, or `None` when it was above the bounds its receiver
    /// named and `cursor` now selects a shorter one.
    async fn encode_relay_part(
        &self,
        node: &ClusterNodeName,
        batch: &RuntimeRecordBatch,
        cursor: &mut RelaySliceCursor,
        channel: RelayDeliveryChannel<'_>,
        delivery: RelayDelivery,
    ) -> Result<Option<EncodedRelayBody>, Report<RemoteDispatchError>> {
        let selected = batch
            .slice(cursor.admitted_rows(), cursor.part_rows())
            .change_context(RemoteDispatchError::Send {
                target: node.clone(),
            })?;
        let decoded_bytes = batch_payload_bytes(selected.batch());
        match cursor.fit_decoded(decoded_bytes) {
            RelayPartFit::Fits => {}
            RelayPartFit::Cut => return Ok(None),
            RelayPartFit::RowTooLarge => return Err(row_above_receive_bounds(node)),
        }
        // A relay delivery answers no waiting caller, so a full queue holds the delivery back
        // rather than failing it.
        let encoding = selected.encode_arrow_ipc(self.executor());
        let batch_ipc = channel
            .while_producer_lives(encoding)
            .await
            .ok_or_else(|| producer_evicted(node, delivery.sequence))?
            .change_context(RemoteDispatchError::Send {
                target: node.clone(),
            })?
            .held_as(&self.held_deliveries);
        let body_bytes = u64::try_from(batch_ipc.len()).assured("body length fits u64");
        match cursor.fit_body(body_bytes) {
            RelayPartFit::Fits => Ok(Some(EncodedRelayBody {
                batch_ipc,
                decoded_bytes,
            })),
            RelayPartFit::Cut => Ok(None),
            RelayPartFit::RowTooLarge => Err(row_above_receive_bounds(node)),
        }
    }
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
    use std::{net::SocketAddr, time::Duration};

    use nervix_execution::{Executor, MemoryClass, OperationLimits};
    use nervix_interconnect::{
        Envelope, PeerReceiveSettings, RelayAdmissionDecision, RelayMessagePosition,
        RelayPayloadRoute, TransportOptions,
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
        let mut outbound = OutboundRelayBody::new(&rows);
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
            route: RelayPayloadRoute::Routed(RelayMessagePosition::new([1; 16], 0)),
            domain: named("default"),
            relay: named("orders"),
            unit: Unit::SINGLE,
            branch: None,
            key: nervix_models::RemoteBranchKey::Unparametrized,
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
        let next = outbound
            .encoded(&dispatcher)
            .await
            .expect("the batch's next destination encodes it again");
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
