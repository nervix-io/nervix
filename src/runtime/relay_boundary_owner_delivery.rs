//! Delivery of a relay batch to the owner of its relay unit on another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** One owner delivery of a batch a producer here made, from its turn on the branch's
//!   channel through the relay's gates and the storage of its acknowledgement records to its
//!   admission, and how it ends: admitted, failed, or carried on to the unit's owner on its current
//!   route, after a route change replaced the one it was sent on or the owner that route names
//!   returned to the cluster it had left.
//! - **Depends on.** The relay part's channel to its owner, the unit's gates and routes, the remote
//!   dispatcher, the interconnect's report of whether a send reached its receiver and of whether
//!   membership lists that receiver, and whether this node's intake closed because it stops.
//! - **Must not know.** Plexus text, placement policy, transactions or connector internals.
//!
//! Such a delivery holds no permit of a gate: it only starts none while a gate is closed. One that is
//! under way when a hold closes the gates waits at the owner's own gates, and a hold that moves the
//! owner ends its channel, after which the batch goes on to the owner that replaces it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns delivery of relay batches to their unit's owner"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "relay membership and channel installation establish retained branch and \
                  delivery handles"
    )
)]

use super::*;
use crate::runtime::{
    relay_sending::Sending, relay_unit::OwnerRoute, remote_dispatch::RemoteDispatchError,
};

/// How a delivery of a batch to the owner of its relay unit on another node ended.
#[derive(Debug)]
pub(in crate::runtime) enum OwnerDelivery {
    /// The owner admitted every row of the batch.
    Admitted,
    /// The rows no owner admitted, whose acknowledgements the delivery failed, with the cause.
    Failed(Box<RelayRejection>),
    /// The unit's route changed before the delivery reached the owner it had named, or that owner
    /// left the cluster before the delivery reached it and has returned since, so no owner
    /// admitted these rows. Their acknowledgements are untouched, and they go to the unit's owner
    /// on its current route.
    Rerouted(Box<RelayRecordBatch>),
}

/// What ended the wait of a delivery whose receiver left the cluster before any send of the delivery
/// reached that node.
pub(in crate::runtime) enum DepartedReceiverWait {
    /// The delivery's channel ended: the route change that replaces the receiver retired it, or the
    /// delivery's producer ended.
    ChannelEnded,
    /// Membership lists the receiver live again.
    ReceiverReturned,
    /// This node is stopping. No route that replaces the receiver is awaited: when every node stops,
    /// failover publishes none, and a stopping node's save holds its installation turn, so none
    /// would reach the node while it saves.
    NodeStopping,
    /// The delivery's admission bound passed first.
    BoundPassed,
}

impl RelayBoundaryServices {
    /// Delivers a producer's batch to the owner that `route` names on another node.
    ///
    /// The owner reports the batch's records alive to their sources once it has admitted them, and
    /// not before. Until then this node holds them on their sources' behalf, so it reports them
    /// alive itself while the delivery waits for its channel, the relay's gates, the storage of its
    /// records, a grant, the owner's admission or the route that replaces an owner that left the
    /// cluster before the delivery reached it. An ingestor's `ACK TIMEOUT` therefore measures how
    /// long its records make no progress, not how long they take to reach their owner.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained channel serializes sequence and publication changes",
            key = "delivery channel incarnation and sequence",
            bound = "one admitted delivery is serialized against channel replacement"
        )
    )]
    pub(in crate::runtime) async fn deliver_to_owner(
        &self,
        sending: Sending<'_>,
        route: &StdArc<OwnerRoute>,
    ) -> OwnerDelivery {
        self.remote_ack_timing
            .keep_alive_while_pending(sending.batch, self.send_to_owner(sending, route))
            .await
    }

    async fn send_to_owner(
        &self,
        sending: Sending<'_>,
        route: &StdArc<OwnerRoute>,
    ) -> OwnerDelivery {
        let Sending {
            domain,
            relay,
            part,
            batch,
            producer,
            ..
        } = sending;
        // A batch on its way to the relay's owner on another node waits for that owner to take
        // it, through every gate, encoding and attempt, until the delivery ends.
        let _waiting = part.unit().relay().held_messages().wait_for_room(batch);
        let Some(dispatcher) = &self.remote_dispatcher else {
            return reject_owner_delivery(batch, RelayRefusal::OwnerDispatcherUnavailable);
        };
        let slot = part.ingress(route);
        let channel = RelayDeliveryChannel::new(&slot, producer);
        // The delivery keeps its turn on the channel until it ends, so the branch's batches reach
        // their owner in the order in which their senders got here.
        let Some(_turn) = channel
            .while_producer_lives(channel.slot.lock_for_delivery())
            .await
            .flatten()
        else {
            return end_unsent_owner_delivery(batch, channel);
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            // A closed gate starts no delivery. No permit is kept on the way: whoever closed a
            // gate would wait for a delivery that itself waits for the owner.
            let closed = match part.unit().try_pass_gates(part.fingerprint()) {
                Ok(_) => break,
                Err(closed) => closed,
            };
            nervix_primitives::select! {
                biased;
                () = channel.cancelled() => return end_unsent_owner_delivery(batch, channel),
                () = closed.wait_open() => {}
            }
        }
        if channel.is_cancelled() {
            return end_unsent_owner_delivery(batch, channel);
        }
        // A graph change that closed the gates installs the unit's owner before it opens them, so a
        // unit without one now has none.
        let Some(owner_node) = route.owner() else {
            return reject_owner_delivery(batch, RelayRefusal::OwnerUnavailable);
        };
        // The delivery's records are stored before its body is encoded, so a delivery that waits
        // for room to store them holds no encoded body meanwhile.
        let timing = dispatcher.registry.timing();
        let deadline = dispatcher.delivery_deadline(timing);
        let forwarded = batch
            .acks
            .iter()
            .map(RemoteDispatcher::forwarded_ack)
            .collect();
        let storage = dispatcher
            .store_pending_acks(owner_node, forwarded, deadline, timing, channel.cancelled())
            .await;
        let mut remote_acks = match storage {
            Ok(RemoteAckStorage::Stored(registrations)) => registrations,
            Ok(RemoteAckStorage::Cancelled { unstored }) => {
                // Nothing was stored for the owner, so the shares this delivery forwarded end
                // here, and each record keeps only the shares its batch holds, which the batch's
                // next delivery or its failure decides.
                for forwarded in unstored {
                    forwarded.ack_success();
                }
                return end_unsent_owner_delivery(batch, channel);
            }
            Err(error) => {
                warn!(
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    scope = %BranchScope::from(&batch.key),
                    target_node = %owner_node,
                    error = %format_args!("{error:#}"),
                    "failed to store the acknowledgements of a relay batch for its owner"
                );
                let reason = format!("{error:#}");
                for ack in &batch.acks {
                    ack.no_ack(reason.clone());
                }
                let cause = error.change_context(RelayRefusal::RemoteAcknowledgements);
                return OwnerDelivery::Failed(RelayRejection::new(batch.clone(), cause));
            }
        };
        let encoding = batch.batch.encode_arrow_ipc(dispatcher.executor());
        let batch_ipc = match channel.while_producer_lives(encoding).await {
            Some(Ok(bytes)) => bytes.held_as(&dispatcher.held_deliveries),
            Some(Err(error)) => {
                for registration in remote_acks.registrations().iter().flatten() {
                    dispatcher.clear_pending_ack(registration);
                }
                for ack in batch.acks.iter() {
                    ack.no_ack(format!("{error:#}"));
                }
                let cause = error.change_context(RelayRefusal::RemoteEncoding);
                return OwnerDelivery::Failed(RelayRejection::new(batch.clone(), cause));
            }
            None => return reject_owner_delivery(batch, channel.cancellation_refusal()),
        };
        let delivery = channel.slot.next_delivery_with_policy(remote_acks.timing());
        let admission_result = dispatcher
            .dispatch_sliced_relay_payload(
                owner_node,
                RelayPayload {
                    ack_timing: remote_acks.timing(),
                    decoded_bytes: crate::runtime_schema::batch_payload_bytes(batch.batch.batch()),
                    delivery,
                    route: RelayPayloadRoute::Ingress,
                    domain: domain.clone(),
                    relay: relay.clone(),
                    unit: part.unit().unit(),
                    branch: part.payload_branch(batch),
                    batch_ipc,
                    metadata: batch.metadata.to_remote(),
                    acks: remote_acks.registrations().to_vec(),
                    admission: None,
                },
                &batch.batch,
                channel,
                deadline,
                Some(&mut remote_acks),
            )
            .await;
        let Err(mut error) = admission_result else {
            return OwnerDelivery::Admitted;
        };
        let admitted = remote_acks.admitted_rows();
        let remaining = batch
            .acks
            .len()
            .checked_sub(admitted)
            .verified("the admission owner counts rows of this batch");
        let unadmitted = Box::new(
            batch
                .slice(admitted, remaining)
                .verified("the unadmitted suffix lies within this batch"),
        );
        let mut owner_returned = false;
        if let RemoteDispatchError::Unreached { .. } = error.current_context()
            && !channel.slot.cancellation().is_cancelled()
            && RemoteDispatchError::receiver_left(&error)
        {
            // The owner the route names left the cluster before any send of the delivery reached
            // it, and this node has not installed the route that replaces that owner yet, which
            // failover publishes and every node installs on its own. Nothing of the delivery
            // reached the owner, so it waits for that route, or for the owner's return, within its
            // admission bound, unless this node is stopping. It keeps its turn meanwhile, so the
            // batches behind it stay behind it. No installation waits for the turn.
            match dispatcher
                .wait_for_departed_receiver(owner_node, channel, deadline)
                .await
            {
                DepartedReceiverWait::ChannelEnded => {}
                DepartedReceiverWait::ReceiverReturned => owner_returned = true,
                DepartedReceiverWait::NodeStopping => {
                    error = error.change_context(RemoteDispatchError::ReceiverLeftWhileStopping {
                        target: owner_node.clone(),
                    });
                }
                DepartedReceiverWait::BoundPassed => {
                    error = error.change_context(RemoteDispatchError::AdmissionTotalTimeout {
                        target: owner_node.clone(),
                        timeout: timing.remote_relay_total_timeout,
                    });
                }
            }
        }
        if error.current_context().nothing_admitted()
            && (channel.slot.cancellation().is_cancelled() || owner_returned)
            && !channel.producer_ended()
        {
            // A route change retired the channel, or the owner the delivery had named returned to
            // the cluster it had left, and that owner certainly admitted none of these rows. They go
            // to the unit's owner on its current route instead.
            debug!(
                domain = domain.as_str(),
                relay = relay.as_str(),
                scope = %BranchScope::from(&batch.key),
                named_owner = %owner_node,
                owner_returned,
                rows = remaining,
                "relay batch that no owner admitted goes to its unit's owner on the current route"
            );
            remote_acks.release_unadmitted();
            return OwnerDelivery::Rerouted(unadmitted);
        }
        warn!(
            domain = domain.as_str(),
            relay = relay.as_str(),
            scope = %BranchScope::from(&batch.key),
            target_node = %owner_node,
            error = %format_args!("{error:#}"),
            "failed to admit relay batch on its owner"
        );
        let reason = format!("{error:#}");
        for registration in remote_acks.registrations()[admitted..].iter().flatten() {
            dispatcher.clear_pending_ack(registration);
        }
        for ack in batch.acks[admitted..].iter() {
            ack.no_ack(reason.clone());
        }
        let cause = error.change_context(RelayRefusal::RemoteAdmission);
        OwnerDelivery::Failed(RelayRejection::new(*unadmitted, cause))
    }
}

impl RemoteDispatcher {
    /// Waits, for a delivery that found `receiver` gone from membership before any send of the
    /// delivery reached that node, until the delivery can carry on or must end: `channel` ends, as
    /// the route change that replaces the receiver or the end of the delivery's producer ends it,
    /// membership lists `receiver` live again, this node is stopping, or `deadline`, the delivery's
    /// admission bound, passes. A node already stopping ends the wait at once.
    pub(in crate::runtime) async fn wait_for_departed_receiver(
        &self,
        receiver: &ClusterNodeName,
        channel: RelayDeliveryChannel<'_>,
        deadline: nervix_primitives::time::Instant,
    ) -> DepartedReceiverWait {
        nervix_primitives::select! {
            biased;
            () = channel.cancelled() => DepartedReceiverWait::ChannelEnded,
            () = self.interconnect.target_returned(receiver) => DepartedReceiverWait::ReceiverReturned,
            () = self.node_stops() => DepartedReceiverWait::NodeStopping,
            () = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::sleep_until(deadline)) => DepartedReceiverWait::BoundPassed,
        }
    }

    /// Resolves once this node is stopping: its intake closed, which never reopens, or the runtime
    /// that owns the intake ended.
    async fn node_stops(&self) {
        let mut intake = self.local_intake.clone();
        let closed = intake
            .wait_for(|intake| *intake == LocalIntake::Closed)
            .await;
        closed.discarded(
            "a closed intake and an ended runtime both mean the node is stopping, and the value \
             seen is not needed",
        );
    }
}

/// Ends a delivery whose channel ended before the delivery sent anything on it. The batch goes to the
/// owner that the unit's current route names, unless the producer itself ended.
fn end_unsent_owner_delivery(
    batch: &RelayRecordBatch,
    channel: RelayDeliveryChannel<'_>,
) -> OwnerDelivery {
    if channel.producer_ended() {
        return reject_owner_delivery(batch, RelayRefusal::ProducerLifetimeEnded);
    }
    OwnerDelivery::Rerouted(Box::new(batch.clone()))
}

/// Fails every record of an owner delivery for `refusal` and gives them back with it, as
/// [`RelayRejection::refused`] does for any dispatch.
fn reject_owner_delivery(batch: &RelayRecordBatch, refusal: RelayRefusal) -> OwnerDelivery {
    OwnerDelivery::Failed(RelayRejection::refused(batch, refusal))
}
