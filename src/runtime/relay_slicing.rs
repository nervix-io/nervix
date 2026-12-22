//! Ordered relay re-slicing after a definitive pre-admission receive-bound refusal.
//!
//! Layer: data plane.
//! - **Owns.** Contiguous row ranges, unchanged delivery identities on refusal and admitted prefixes.
//! - **Depends on.** Runtime batch slicing, retained channels and remote admission ownership.
//! - **Must not know.** Models, placement decisions or connector protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns bounded relay re-slicing")
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{RelayPayload, RelaySliceCursor};
use nervix_models::ClusterNodeName;
use nervix_primitives::time::Instant;

use super::{
    relay_boundary::{RelayDeliveryChannel, UnusedRelayPosition},
    remote_dispatch::{PendingRemoteAckDelivery, RemoteDispatchError, RemoteDispatcher},
};
use crate::runtime_schema::{RuntimeRecordBatch, batch_payload_bytes};

impl RemoteDispatcher {
    /// The ordinary path sends the original shared body once. A refusal creates no receiver
    /// attempt, so its sequence can carry a smaller prefix; accepted prefixes keep their ACKs.
    pub(super) async fn dispatch_sliced_relay_payload(
        &self,
        node: &ClusterNodeName,
        mut payload: RelayPayload,
        batch: &RuntimeRecordBatch,
        channel: RelayDeliveryChannel<'_>,
        deadline: Instant,
        mut acknowledgements: Option<&mut PendingRemoteAckDelivery>,
    ) -> Result<(), Report<RemoteDispatchError>> {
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
                        branch: payload.branch,
                        key: payload.key.clone(),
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
    use super::*;
    use crate::{
        runtime::{
            Runtime, remote_dispatch::RemoteAckStorage, test_fixtures::attach_loopback_cluster,
        },
        runtime_ack::{AckOutcome, AckSet},
    };

    /// The process epoch of the receiver run that admits the fixture's rows.
    const RECEIVER_RUN: u64 = 7;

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
