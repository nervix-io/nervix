//! Delivery of a relay batch to the owner of its relay unit on another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** One owner delivery of a batch a producer here made, from its turn on the branch's
//!   channel through the relay's gates to its admission, and how it ends: admitted, failed, or
//!   carried on to the unit's owner on its current route, after a route change replaced the one it
//!   was sent on or the owner that route names returned to the cluster it had left.
//! - **Depends on.** The relay part's channel to its owner, the unit's gates and routes, the remote
//!   dispatcher and its report of how many rows the owner admitted, the interconnect's report of
//!   whether membership lists that owner, and whether this node's intake closed because it stops.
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
    relay_ask::{OutboundBatch, OutboundShares, SharedRelayBody},
    relay_sending::Sending,
    relay_slicing::{DeliveryEnd, OutboundDelivery},
    relay_unit::OwnerRoute,
    remote_dispatch::RemoteDispatchError,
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

/// What ended the wait of a delivery whose receiver left the cluster while it held nothing of the
/// delivery's rows.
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
    /// alive itself while the delivery waits for its channel, the relay's gates, what its asks need
    /// on this node, a grant, the owner's admission or the route that replaces an owner that left
    /// the cluster before it took the delivery. An ingestor's `ACK TIMEOUT` therefore measures how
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
        // A closed gate starts no delivery.
        let gates_open = part.unit().wait_for_open_gates(part.fingerprint_of(batch));
        nervix_primitives::select! {
            biased;
            () = channel.cancelled() => return end_unsent_owner_delivery(batch, channel),
            () = gates_open => {}
        }
        // A graph change that closed the gates installs the unit's owner before it opens them, so a
        // unit without one now has none.
        let Some(owner_node) = route.owner() else {
            return reject_owner_delivery(batch, RelayRefusal::OwnerUnavailable);
        };
        // What is left is the batch's way to its owner, on which each of the relay's branches has one
        // batch at a time.
        sending.depart();
        let timing = dispatcher.registry.timing();
        let deadline = dispatcher.delivery_deadline(timing);
        // The owner answers one further share of each row. The batch keeps its own, which its next
        // delivery or its failure decides if this owner does not take the row.
        let end = dispatcher
            .deliver(OutboundDelivery {
                node: owner_node,
                batch: OutboundBatch {
                    domain,
                    relay,
                    part,
                    records: batch,
                    route: &RelayPayloadRoute::Ingress,
                    shares: OutboundShares::Forwarded(&batch.acks),
                    body: &SharedRelayBody::default(),
                    timing,
                },
                channel,
                deadline,
            })
            .await;
        let DeliveryEnd::Undelivered {
            admitted_rows: admitted,
            mut error,
        } = end
        else {
            return OwnerDelivery::Admitted;
        };
        if admitted == 0 && error.current_context().nothing_admitted() && channel.producer_ended() {
            return reject_owner_delivery(batch, RelayRefusal::ProducerLifetimeEnded);
        }
        let remaining = batch
            .acks
            .len()
            .checked_sub(admitted)
            .verified("the delivery counts rows of this batch");
        let unadmitted = Box::new(
            batch
                .slice(admitted, remaining)
                .verified("the unadmitted suffix lies within this batch"),
        );
        let mut owner_returned = false;
        if error.current_context().nothing_admitted()
            && !channel.slot.cancellation().is_cancelled()
            && RemoteDispatchError::receiver_left(&error)
        {
            // The owner the route names left the cluster while it held nothing of these rows, and
            // this node has not installed the route that replaces that owner yet, which failover
            // publishes and every node installs on its own. The delivery waits for that route, or
            // for the owner's return, within its admission bound, unless this node is stopping. It
            // keeps its turn meanwhile, so the batches behind it stay behind it. No installation
            // waits for the turn.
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
        for ack in &batch.acks[admitted..] {
            ack.no_ack(reason.clone());
        }
        let cause = error.change_context(RelayRefusal::RemoteAdmission);
        OwnerDelivery::Failed(RelayRejection::new(*unadmitted, cause))
    }
}

impl RemoteDispatcher {
    /// Waits, for a delivery that found `receiver` gone from membership while that node held nothing
    /// of its rows, until the delivery can carry on or must end: `channel` ends, as the route change
    /// that replaces the receiver or the end of the delivery's producer ends it, membership lists
    /// `receiver` live again, this node is stopping, or `deadline`, the delivery's admission bound,
    /// passes. A node already stopping ends the wait at once.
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
