//! Ordered relay re-slicing after a definitive pre-admission receive-bound refusal.
//!
//! Layer: data plane.
//! - **Owns.** The one encoded body a batch's deliveries share, contiguous row ranges, unchanged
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
use nervix_interconnect::{RelayPayload, RelaySliceCursor};
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    publication::ArcSwap,
    sync::{OnceCell, StdArc},
    time::Instant,
};

use super::{
    relay_boundary::{RelayDeliveryChannel, UnusedRelayPosition},
    remote_dispatch::{PendingRemoteAckDelivery, RemoteDispatchError, RemoteDispatcher},
};
use crate::runtime_schema::{ArrowBodyError, RuntimeRecordBatch, batch_payload_bytes};

/// The one encoded body that every delivery of a batch taking its rows whole carries.
///
/// The first delivery that needs the body encodes it within its own turn on its channel, which is
/// what keeps the batches of a branch in order. The others wait for that and carry the same
/// allocation.
#[derive(Debug)]
pub(super) struct SharedRelayBody(ArcSwap<OnceCell<EncodedRelayBody>>);

impl Default for SharedRelayBody {
    fn default() -> Self {
        Self(ArcSwap::from_pointee(OnceCell::new()))
    }
}

/// The encoded body of a whole batch, beside what its rows decode into.
#[derive(Debug, Clone)]
pub(super) struct EncodedRelayBody {
    pub(super) batch_ipc: ChargedBytes,
    pub(super) decoded_bytes: u64,
}

/// One batch on its way to one other node: its rows, and the encoded body it shares with the batch's
/// other deliveries.
///
/// A delivery whose receiver asks for the batch in parts gives the body back first: a part waits for
/// relay memory of its own, and deliveries that kept whole bodies through that wait could keep the
/// memory from one another for good. The batch's next delivery encodes the body again.
pub(super) struct OutboundRelayBody<'a> {
    rows: &'a RuntimeRecordBatch,
    shared: &'a SharedRelayBody,
    /// The encoding this delivery carries.
    carried: Option<StdArc<OnceCell<EncodedRelayBody>>>,
}

impl<'a> OutboundRelayBody<'a> {
    pub(super) fn new(rows: &'a RuntimeRecordBatch, shared: &'a SharedRelayBody) -> Self {
        Self {
            rows,
            shared,
            carried: None,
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
        let encoding = self.shared.0.load_full();
        let encoded = encoding
            .get_or_try_init(|| async {
                let batch_ipc = self.rows.encode_arrow_ipc(dispatcher.executor()).await?;
                Ok::<_, Report<ArrowBodyError>>(EncodedRelayBody {
                    batch_ipc: batch_ipc.held_as(&dispatcher.held_deliveries),
                    decoded_bytes: batch_payload_bytes(self.rows.batch()),
                })
            })
            .await?
            .clone();
        self.carried = Some(encoding);
        Ok(encoded)
    }

    /// Give back the encoded body the batch's next delivery would have shared. Another delivery that
    /// carries it already keeps it until it ends, and one that encoded the batch anew keeps that.
    pub(super) fn give_back(&mut self) {
        if let Some(encoding) = self.carried.take() {
            self.shared
                .0
                .compare_and_swap(&encoding, StdArc::new(OnceCell::new()));
        }
    }
}

impl RemoteDispatcher {
    /// The ordinary path sends the original shared body once. A refusal creates no receiver
    /// attempt, so its sequence can carry a smaller prefix; accepted prefixes keep their ACKs. The
    /// delivery holds no whole body once its receiver asked for the batch in parts.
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
                let RemoteDispatchError::ReceiveBounds { bounds, .. } = error.current_context()
                else {
                    return Err(error);
                };
                let mut cursor = RelaySliceCursor::new(batch.batch().num_rows());
                cursor.refuse(*bounds);
                let mut delivery = payload.delivery;
                unused_position.retain(delivery);
                if cursor.total_rows() == 0 {
                    return Err(error);
                }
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
                    let selected = batch
                        .slice(cursor.admitted_rows(), cursor.part_rows())
                        .change_context(RemoteDispatchError::Send {
                            target: node.clone(),
                        })?;
                    let decoded = batch_payload_bytes(selected.batch());
                    let bounds = cursor
                        .receive_bounds()
                        .assured("a sizing refusal supplied receive bounds");
                    if decoded > bounds.relay_decoded_bytes.get() {
                        if cursor.shrink() {
                            continue;
                        }
                        #[cfg(feature = "testing")]
                        self.fault_injection.observe_capability_relay_refusal(
                            &payload.domain,
                            node,
                            delivery,
                            batch.batch().num_rows(),
                        );
                        return Err(Report::new(RemoteDispatchError::RowAboveReceiveBounds {
                            target: node.clone(),
                        }));
                    }
                    // A relay delivery answers no waiting caller, so a full queue holds the
                    // delivery back rather than failing it.
                    let encoding = selected.encode_arrow_ipc(self.executor());
                    let encoded = channel
                        .while_producer_lives(encoding)
                        .await
                        .ok_or_else(|| producer_evicted(node, delivery.sequence))?
                        .change_context(RemoteDispatchError::Send {
                            target: node.clone(),
                        })?
                        .held_as(&self.held_deliveries);
                    if u64::try_from(encoded.len()).assured("body length fits u64")
                        > bounds.relay_batch_bytes.get()
                    {
                        if cursor.shrink() {
                            continue;
                        }
                        #[cfg(feature = "testing")]
                        self.fault_injection.observe_capability_relay_refusal(
                            &payload.domain,
                            node,
                            delivery,
                            batch.batch().num_rows(),
                        );
                        return Err(Report::new(RemoteDispatchError::RowAboveReceiveBounds {
                            target: node.clone(),
                        }));
                    }
                    let end = cursor
                        .admitted_rows()
                        .checked_add(cursor.part_rows())
                        .assured("the selected range fits the batch");
                    let mut part = RelayPayload {
                        ack_timing: payload.ack_timing,
                        delivery,
                        decoded_bytes: decoded,
                        route: payload
                            .route
                            .at_offset(cursor.admitted_rows().arch_into())
                            .verified("the original relay position covers the whole batch"),
                        domain: payload.domain.clone(),
                        relay: payload.relay.clone(),
                        unit: payload.unit,
                        branch: payload.branch.clone(),
                        batch_ipc: encoded,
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
                            if let RemoteDispatchError::ReceiveBounds { bounds, .. } =
                                error.current_context()
                            {
                                delivery = part.delivery;
                                unused_position.retain(delivery);
                                cursor.refuse(*bounds);
                            } else {
                                return Err(error);
                            }
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

fn producer_evicted(node: &ClusterNodeName, sequence: u64) -> Report<RemoteDispatchError> {
    Report::new(RemoteDispatchError::BranchEvicted {
        target: node.clone(),
        sequence,
    })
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
