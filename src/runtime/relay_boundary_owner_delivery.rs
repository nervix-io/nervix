//! Delivery of a relay batch to the owner of its relay unit on another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** One owner delivery of a batch a producer here made, from its turn on the branch's
//!   channel through the relay's gates to its admission, and how it ends: admitted, failed, or
//!   carried on to the unit's owner on its current route, after a route change replaced the one it
//!   was sent on, the owner that route names returned to the cluster it had left, or a later
//!   revision confirmed that route for an owner that had given the batch back.
//! - **Depends on.** The relay part's channel to its owner, the unit's gates and routes, the remote
//!   dispatcher and its report of how many rows the owner admitted, the interconnect's report of
//!   whether membership lists that owner, whether this node's intake closed because it stops, and
//!   whether an installation in the relay's domain waits for work in hand.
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
    relay_slicing::{AdmittedRows, DeliveryEnd, OutboundDelivery, UnadmittedRows},
    relay_unit::{OwnerRoute, RelayUnit},
    remote_dispatch::RemoteDispatchError,
};

/// How a delivery of a batch to the owner of its relay unit on another node ended.
#[derive(Debug)]
pub(in crate::runtime) enum OwnerDelivery {
    /// The owner admitted every row of the batch.
    Admitted,
    /// The rows no owner admitted, whose acknowledgements the delivery failed, with the cause.
    Failed(Box<RelayRejection>),
    /// No owner admitted these rows, and the unit's current route leads on: it changed since the
    /// delivery was sent, or the owner it names can be asked again. Their acknowledgements are
    /// untouched.
    Rerouted(Box<RelayRecordBatch>),
}

/// What ended the standstill of a delivery whose receiver holds nothing of its rows and takes none of
/// them along the route the delivery was sent on.
pub(in crate::runtime) enum StandstillEnd {
    /// The delivery's channel ended: the route change that replaces the receiver retired it, or the
    /// delivery's producer ended.
    ChannelEnded,
    /// What kept the receiver from taking the rows is over, so it can be asked again.
    ReceiverCanTakeThem,
    /// This node is stopping. No other route is awaited: when every node stops, failover publishes
    /// none, and a stopping node's save holds its installation turn, so none would reach the node
    /// while it saves.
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
        let admitted = AdmittedRows::default();
        let unadmitted = UnadmittedRows {
            batch: sending.batch,
            admitted: &admitted,
        };
        self.remote_ack_timing
            .keep_alive_while_pending(&unadmitted, self.send_to_owner(sending, route, &admitted))
            .await
    }

    async fn send_to_owner(
        &self,
        sending: Sending<'_>,
        way: &StdArc<OwnerRoute>,
        admitted_so_far: &AdmittedRows,
    ) -> OwnerDelivery {
        let Sending {
            runtime,
            domain,
            relay,
            part,
            batch,
            producer,
            departure: _,
        } = sending;
        // A batch on its way to the relay's owner on another node waits for that owner to take
        // it, through every gate, encoding and attempt, until the delivery ends.
        let _waiting = part.unit().relay().held_messages().wait_for_room(batch);
        let Some(dispatcher) = &self.remote_dispatcher else {
            return reject_owner_delivery(batch, RelayRefusal::OwnerDispatcherUnavailable);
        };
        let slot = part.ingress(way);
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
        // The unit's route may have changed while the batch waited. One that a later revision put in
        // the place of this one, and that leads to the same owner, goes on where this one was.
        let route = part.unit().owner_route();
        if !route.is_same_way(way) {
            return end_unsent_owner_delivery(batch, channel);
        }
        // A graph change that closed the gates installs the unit's owner before it opens them, so a
        // unit without one now has none.
        let Some(owner_node) = route.owner() else {
            return reject_owner_delivery(batch, RelayRefusal::OwnerUnavailable);
        };
        // The owner can still be installing the change this route came from. The revision tells it to
        // hold the rows until it has.
        let followed = route.installed_by();
        // What is left is the batch's way to its owner, on which each of the relay's branches has one
        // batch at a time.
        sending.depart();
        let timing = dispatcher.registry.timing();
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
                    route: &RelayPayloadRoute::Ingress {
                        installed_by: followed,
                    },
                    shares: OutboundShares::Forwarded(&batch.acks),
                    body: &SharedRelayBody::default(),
                    timing,
                },
                channel,
                admitted: admitted_so_far,
                deadline: dispatcher.delivery_deadline(timing),
            })
            .await;
        let DeliveryEnd::Undelivered {
            admitted_rows: admitted,
            deadline,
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
        let mut owner_can_take_them = false;
        if error.current_context().nothing_admitted() && !channel.slot.cancellation().is_cancelled()
        {
            // The owner holds nothing of these rows, and this node's route still leads to it. Where
            // they can go shows once this node installed the graph that settles whose the unit is,
            // which every node does on its own. The delivery waits for that within its admission
            // bound, unless this node is stopping or that installation itself waits for work in
            // hand. It keeps its turn meanwhile, so the batches behind it stay behind it. No
            // installation waits for the turn.
            let standstill = if RemoteDispatchError::receiver_left(&error) {
                // The owner left the cluster. Failover publishes the route that replaces it.
                let end = dispatcher
                    .wait_for_departed_receiver(owner_node, channel, deadline)
                    .await;
                Some(end)
            } else if let RemoteDispatchError::OwnedElsewhere { .. } = error.current_context() {
                // The owner runs a newer graph, which gives the unit to another node. This node may
                // also skip that graph and go on to one that gives the unit back. Either way its
                // next route comes with an installation, which must not wait for this delivery.
                let later_route = runtime.later_owner_route(part.unit(), followed);
                let standstill = dispatcher.stand_still(later_route, channel, deadline);
                nervix_primitives::select! {
                    biased;
                    end = standstill => Some(end),
                    () = runtime.installation_waits_for_work(domain) => {
                        error = error.change_context(RemoteDispatchError::NoRouteBeforeWorkEnds {
                            target: owner_node.clone(),
                        });
                        None
                    }
                }
            } else {
                None
            };
            match standstill {
                None | Some(StandstillEnd::ChannelEnded) => {}
                Some(StandstillEnd::ReceiverCanTakeThem) => owner_can_take_them = true,
                Some(StandstillEnd::NodeStopping) => {
                    error = error.change_context(RemoteDispatchError::NoRouteWhileStopping {
                        target: owner_node.clone(),
                    });
                }
                Some(StandstillEnd::BoundPassed) => {
                    error = error.change_context(RemoteDispatchError::AdmissionTotalTimeout {
                        target: owner_node.clone(),
                        timeout: timing.remote_relay_total_timeout,
                    });
                }
            }
        }
        if error.current_context().nothing_admitted()
            && (channel.slot.cancellation().is_cancelled() || owner_can_take_them)
            && !channel.producer_ended()
        {
            // A route change retired the channel, or the owner the delivery had named can be asked
            // again, and that owner certainly admitted none of these rows. They go to the unit's
            // owner on its current route.
            debug!(
                domain = domain.as_str(),
                relay = relay.as_str(),
                scope = %BranchScope::from(&batch.key),
                named_owner = %owner_node,
                owner_can_take_them,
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

impl Runtime {
    /// Resolves once the route to the owner of `unit` stands under a later committed revision than
    /// `followed`: another route took its place, or this node applied a later revision that keeps it.
    ///
    /// Such a delivery then names that later revision, so an owner that is still behind it holds the
    /// delivery instead of giving it back.
    pub(in crate::runtime) async fn later_owner_route(
        &self,
        unit: &RelayUnit,
        followed: Option<u64>,
    ) {
        let mut revisions = self.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // A node installs a revision's routes before it counts the revision as applied, so the
            // route that is installed now stands under it.
            let applied = revisions.borrow_and_update().latest();
            unit.confirm_route(applied);
            let route = unit.owner_route();
            if route.installed_by() > followed {
                return;
            }
            nervix_primitives::select! {
                biased;
                () = route.replaced().cancelled() => {}
                changed = revisions.changed() => {
                    changed.assured("the runtime that owns the sender outlives this borrow of it");
                }
            }
        }
    }
}

impl RemoteDispatcher {
    /// Waits, for a delivery that found `receiver` gone from membership while that node held nothing
    /// of its rows, until membership lists `receiver` live again or the standstill ends otherwise.
    pub(in crate::runtime) async fn wait_for_departed_receiver(
        &self,
        receiver: &ClusterNodeName,
        channel: RelayDeliveryChannel<'_>,
        deadline: nervix_primitives::time::Instant,
    ) -> StandstillEnd {
        let returned = self.interconnect.target_returned(receiver);
        self.stand_still(returned, channel, deadline).await
    }

    /// Waits until a delivery whose receiver holds nothing of its rows can carry on or must end:
    /// `receiver_can_take_them` resolves, `channel` ends, as the route change that replaces the
    /// receiver or the end of the delivery's producer ends it, this node is stopping, or `deadline`,
    /// the delivery's admission bound, passes. A node already stopping ends the wait at once.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller names the event after which the receiver can take the rows"
        )
    )]
    async fn stand_still(
        &self,
        receiver_can_take_them: impl Future<Output = ()>,
        channel: RelayDeliveryChannel<'_>,
        deadline: nervix_primitives::time::Instant,
    ) -> StandstillEnd {
        nervix_primitives::select! {
            biased;
            () = channel.cancelled() => StandstillEnd::ChannelEnded,
            () = receiver_can_take_them => StandstillEnd::ReceiverCanTakeThem,
            () = self.node_stops() => StandstillEnd::NodeStopping,
            () = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::sleep_until(deadline)) => StandstillEnd::BoundPassed,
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
