//! Delivery of a relay batch to the owner of its relay unit on another node, and the gates a
//! batch passes on its way into an owner's buffer.
//!
//! Layer: data plane.
//!
//! - **Owns.** How a batch passes the relay's gates into an owner's buffer: as a batch a producer
//!   here made, or as one the relay already accepted, which another node delivered to the owner
//!   here. One owner delivery of such a batch to an owner on another node, from its dispatch gates
//!   through the storage of its acknowledgement records to its admission, and how it ends:
//!   admitted, failed, or carried on to the unit's owner on its current route, after a route
//!   change replaced the one it was sent on before the owner there admitted it, or the owner that
//!   route names returned to the cluster it had left.
//! - **Depends on.** The relay boundary's channels, routes and dispatch gates, the remote
//!   dispatcher, the interconnect's report of whether a send reached its receiver and of whether
//!   membership lists that receiver, and whether this node's intake closed because it stops.
//! - **Must not know.** Plexus text, placement policy, transactions or connector internals.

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
    relay_channel::RelayDispatchPermit,
    relay_delivery_charge::{
        DeliveryCourse, DeliveryPreparation, PreparationStep, PreparedDelivery,
    },
    relay_slicing::{EncodedRelayBody, OutboundRelayBody},
    remote_dispatch::RemoteDispatchError,
};

/// How a delivery of a batch to the owner of its relay unit on another node ended.
#[derive(Debug)]
pub(in crate::runtime) enum OwnerDelivery {
    /// The owner admitted every row of the batch.
    Admitted,
    /// The rows no owner admitted, whose acknowledgements the delivery failed, with the cause.
    Failed(Box<RelayRejection>),
    /// The unit's route changed before the owner the delivery had named admitted these rows, or
    /// that owner left the cluster before the delivery reached it and has returned since, so no
    /// owner admitted them. Their acknowledgements are untouched, and they go to the unit's owner
    /// on its current route.
    Rerouted(Box<RelayRecordBatch>),
}

/// What ended the wait of a delivery whose owner left the cluster before any send of the delivery
/// reached that owner.
enum DepartedOwnerWait {
    /// The delivery's channel ended: the route change that replaces the owner retired it, or the
    /// delivery's producer ended.
    ChannelEnded,
    /// A forced-recovery swap on this node armed lost-owner handoff for this unit, so the
    /// delivery hands its unadmitted rows over to the relay's services and unblocks its producer.
    HandOffToSwap,
    /// Membership lists the owner live again.
    OwnerReturned,
    /// This node is stopping. No route that replaces the owner is awaited: when every node stops,
    /// failover publishes none, and the node's save would wait for it without end.
    NodeStopping,
    /// The delivery's admission bound passed first.
    BoundPassed,
}

/// How a batch passes the relay's gates on its way into an owner's buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum OwnerEntry {
    /// A producer's batch, which every engaged gate holds back.
    Produced,
    /// A batch another node delivered to the relay's owner here and was told this node took in.
    /// The relay already accepted it, so it passes the gates as the owner's own fan-out does: only
    /// a hold that changes the routes the relay hands its batches on by keeps it back, and a hold
    /// that waits for the relay to empty lets it through, so the relay empties by taking it in and
    /// handing it on.
    Accepted,
}

/// The permits a batch holds while it passes the relay's gates, as its [`OwnerEntry`] takes them.
pub(super) enum OwnerEntryPermits<'gate> {
    Produced {
        _unit: Option<RelayDispatchPermit<'gate>>,
        _relay: RelayDispatchPermit<'gate>,
        _branches: Vec<OwnedRelayDispatchPermit>,
    },
    Accepted {
        _permits: OwnerHandOnPermits,
    },
}

/// Where the batch of one delivery to an owner on another node comes from. A producer's lifetime
/// belongs only to a batch a producer here made, so a batch the relay already accepted never
/// carries one.
#[derive(Clone, Copy)]
pub(super) enum OwnerDeliverySource<'token> {
    /// A producer here made the batch. When the producer has a lifetime of its own, its end also
    /// ends the delivery's waits for the relay's gates and for its channel.
    Producer {
        lifetime: Option<&'token CancellationToken>,
    },
    /// Another node delivered the batch to the relay's owner here, and the relay accepted it; a
    /// route change moved the owner before this node's buffer took it in. No producer here can end
    /// the delivery's waits.
    Accepted,
    /// The relay's own deferred-handoff drainer delivering a batch that a forced-recovery swap
    /// handed off while the previous owner was gone. Passes gates as [`OwnerEntry::Accepted`] and
    /// never appends a duplicate copy onto the back of the deferred queue.
    Deferred,
}

impl<'token> OwnerDeliverySource<'token> {
    /// How the batch passes the relay's gates on this node.
    fn entry(self) -> OwnerEntry {
        match self {
            Self::Producer { .. } => OwnerEntry::Produced,
            Self::Accepted | Self::Deferred => OwnerEntry::Accepted,
        }
    }

    /// The producer lifetime that also ends the delivery's waits, when the batch has one.
    fn producer_lifetime(self) -> Option<&'token CancellationToken> {
        match self {
            Self::Producer { lifetime } => lifetime,
            Self::Accepted | Self::Deferred => None,
        }
    }

    /// Whether this delivery may hand unadmitted rows over to [`DeferredOwnerDeliveries`] during
    /// an active forced-recovery swap (every caller except the drainer itself).
    fn can_defer(self) -> bool {
        !matches!(self, Self::Deferred)
    }
}

impl RelayBoundaryServices {
    /// Takes the permits `entry` passes the relay's gates with on its way into the owner's buffer
    /// of `unit`, on this node or on another: a producer's batch enters the gate of `unit`, the
    /// relay's gate `relay_gate` and the gates of its branch, and a batch the relay already accepted
    /// takes the hand-on of the first two, as the owner's fan-out does.
    pub(super) async fn pass_owner_gates<'gate>(
        &'gate self,
        relay_gate: &'gate RelayDispatchGate,
        unit: Unit,
        key: &Option<BranchKey>,
        entry: OwnerEntry,
    ) -> OwnerEntryPermits<'gate> {
        match entry {
            OwnerEntry::Produced => {
                let unit_permit = match self.unit_dispatch_gate(unit) {
                    Some(gate) => Some(gate.acquire_dispatch().await),
                    None => None,
                };
                let relay_permit = relay_gate.acquire_dispatch().await;
                let branch_permits = self.fanout.acquire_branch_dispatch_gates(key).await;
                OwnerEntryPermits::Produced {
                    _unit: unit_permit,
                    _relay: relay_permit,
                    _branches: branch_permits,
                }
            }
            OwnerEntry::Accepted => {
                let permits = self.acquire_owner_hand_on(unit).await;
                OwnerEntryPermits::Accepted { _permits: permits }
            }
        }
    }

    /// Takes in a batch another node delivered to this relay's owner here, as a node's handler of
    /// that delivery does: what counts the batch before the handler reports its admission, and its
    /// entry into the owner's buffer once it has.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn inject_owner_delivery<'a>(
        &'a self,
        unit: Unit,
        batch: &'a RelayRecordBatch,
    ) -> impl std::future::Future<Output = RelayDispatchResult> + 'a {
        let received = self.begin_received_admission(unit);
        async move {
            let _received = received;
            self.enqueue_owner_batch_as(batch, unit, OwnerEntry::Accepted)
                .await
        }
    }

    /// Delivers `batch` to the owner of `unit` on another node.
    ///
    /// The owner reports the batch's records alive to their sources once it has admitted them, and
    /// not before. Until then this node holds them on their sources' behalf, so it reports them
    /// alive itself while the delivery waits for its gates, its channel, the storage of its
    /// records, a grant, the owner's admission or the route that replaces an owner that left the
    /// cluster before the delivery reached it. An ingestor's `ACK TIMEOUT` therefore measures how
    /// long its records make no progress, not how long they take to reach their owner.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained channel serializes sequence and publication changes",
            key = "delivery channel incarnation and sequence",
            bound = "one admitted delivery is serialized against channel replacement and its \
                     dispatch gate"
        )
    )]
    pub(in crate::runtime) async fn dispatch_to_owner(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        batch: &RelayRecordBatch,
        unit: Unit,
    ) -> OwnerDelivery {
        let branch = self.channels.bind_relay(&batch.key, unit);
        self.dispatch_to_owner_through(domain, relay, unit, batch, &branch, None)
            .await
    }

    /// Moves `batch` on to the owner of `unit` on another node: another node delivered it to the
    /// relay's owner here, and the route moved the owner before this node's buffer took it in. The
    /// relay already accepted the batch, so it passes this node's gates as the owner's fan-out does,
    /// see [`OwnerEntry::Accepted`], and this node counts it until the owner it moves on to has
    /// counted it in turn.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained channel serializes sequence and publication changes",
            key = "delivery channel incarnation and sequence",
            bound = "one admitted delivery is serialized against channel replacement and its \
                     dispatch gate"
        )
    )]
    pub(in crate::runtime) async fn forward_accepted_to_owner(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        batch: &RelayRecordBatch,
        unit: Unit,
    ) -> OwnerDelivery {
        let branch = self.channels.bind_relay(&batch.key, unit);
        // The wait borrows the delivery where this call keeps it, as `Self::deliver_to_owner` says.
        let delivery = std::pin::pin!(self.deliver_to_owner(
            domain,
            relay,
            unit,
            batch,
            &branch,
            OwnerDeliverySource::Accepted,
        ));
        self.remote_ack_timing
            .keep_alive_while_pending(batch, delivery)
            .await
    }

    /// Delivers `batch` to the owner of `unit` on another node through the channels of the branch
    /// incarnation `branch`, as [`Self::dispatch_to_owner`] does, for the producer whose own
    /// lifetime `producer_lifetime` names when it has one.
    pub(super) async fn dispatch_to_owner_through(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        branch: &RelayBranchChannels,
        producer_lifetime: Option<&CancellationToken>,
    ) -> OwnerDelivery {
        // The wait borrows the delivery where this call keeps it, as `Self::deliver_to_owner` says.
        let delivery = std::pin::pin!(self.deliver_to_owner(
            domain,
            relay,
            unit,
            batch,
            branch,
            OwnerDeliverySource::Producer {
                lifetime: producer_lifetime,
            },
        ));
        self.remote_ack_timing
            .keep_alive_while_pending(batch, delivery)
            .await
    }

    /// Delivers `batch` to the owner of `unit` on another node, through the channels of `branch`.
    ///
    /// Its callers pin the delivery where they keep it and lend it to the wait that keeps its
    /// acknowledgements alive. That wait takes its work by value, and an `async fn` keeps a future
    /// handed to it twice, as its argument and inside the future it awaits. Through its gates, its
    /// one charge, its question and its parts the delivery keeps more than any other step of a
    /// producer that hands a batch to a relay, so handed over by value it would be kept twice in the
    /// future of every producer that can reach a relay on another node, an emitter's or a
    /// processor's error arms included.
    pub(super) async fn deliver_to_owner(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        branch: &RelayBranchChannels,
        source: OwnerDeliverySource<'_>,
    ) -> OwnerDelivery {
        // A batch on its way to the relay's owner on another node waits for that owner to take
        // it, through every gate, encoding and attempt, until the delivery ends.
        let _waiting = self.fanout.held_messages().wait_for_room(batch);
        let producer_lifetime = source.producer_lifetime();
        if source.can_defer() {
            // Wait outside the relay's gates for any earlier deferred batches of this branch to
            // drain (or for a retry swap to arm handoff on this unit) so post-swap batches never
            // overtake handed-off ones and never block a swap's gate fence.
            let drained = self
                .deferred_owner_deliveries
                .wait_until_drained_or_handoff(unit, &batch.key);
            if let Some(lifetime) = producer_lifetime {
                if lifetime.run_until_cancelled(drained).await.is_none() {
                    return reject_owner_delivery(batch, RelayRefusal::ProducerLifetimeEnded);
                }
            } else {
                drained.await;
            }
        }
        let _send = RelayOwnerSend::begin(self.transit_for_unit(unit));
        let dispatch_gate = self.fanout.dispatch_gate();
        let permits = self.pass_owner_gates(&dispatch_gate, unit, &batch.key, source.entry());
        let permits = match producer_lifetime {
            Some(lifetime) => lifetime.run_until_cancelled(permits).await,
            None => Some(permits.await),
        };
        let Some(permits) = permits else {
            return reject_owner_delivery(batch, RelayRefusal::ProducerLifetimeEnded);
        };
        let Some(RelayUnitOwner {
            node: owner_node,
            installed_by,
        }) = self.owner_of(unit)
        else {
            return reject_owner_delivery(batch, RelayRefusal::OwnerUnavailable);
        };
        let Some(dispatcher) = &self.remote_dispatcher else {
            return reject_owner_delivery(batch, RelayRefusal::OwnerDispatcherUnavailable);
        };
        if owner_node == *dispatcher.local_node_id() {
            // A route change that the gates held this delivery back for moved the unit to this
            // node. Its owner buffer here takes the batch.
            return OwnerDelivery::Rerouted(Box::new(batch.clone()));
        }
        if self
            .deferred_owner_deliveries
            .matches_active_handoff(unit, &owner_node)
        {
            // A forced-recovery swap on this node is replacing `owner_node`. Hand the batch to
            // this relay's deferred queue without attempting to contact the departed owner so the
            // producer unblocks immediately and the swap can finish and publish the new owner.
            if source.can_defer()
                && self.try_defer_for_lost_owner(domain, relay, unit, &owner_node, batch)
            {
                return OwnerDelivery::Admitted;
            }
            return OwnerDelivery::Rerouted(Box::new(batch.clone()));
        }
        // The channel is taken under the gates, so it belongs to the route the owner above was
        // read from, including a route change the gates held this delivery back for.
        let ingress_slot = branch.ingress();
        let channel = RelayDeliveryChannel::new(&ingress_slot, producer_lifetime);
        let Some(slot) = channel
            .while_producer_lives(channel.slot.lock_for_delivery())
            .await
            .flatten()
        else {
            return self.end_unsent_owner_delivery(
                domain,
                relay,
                unit,
                &owner_node,
                branch,
                batch,
                channel,
                source,
            );
        };
        // The delivery takes everything it holds of this node's relay memory as one charge, while
        // it holds none of it: its body, the records of its rows and its question to the owner. No
        // step after that waits for relay memory, so an owner that holds the delivery back is asked
        // again without the delivery waiting behind others that wait for memory.
        let timing = dispatcher.registry.timing();
        let deadline = dispatcher.delivery_deadline(timing);
        let forwarded = batch
            .acks
            .iter()
            .map(RemoteDispatcher::forwarded_ack)
            .collect();
        let course = DeliveryCourse {
            node: &owner_node,
            channel,
            deadline,
            timing,
        };
        let payload_of = |encoded: EncodedRelayBody, acks, delivery| RelayPayload {
            ack_timing: timing,
            decoded_bytes: encoded.decoded_bytes,
            delivery,
            // The owner can still be installing the change this route came from. The revision tells
            // it to hold the rows until it has, rather than to refuse them.
            route: RelayPayloadRoute::Ingress { installed_by },
            domain: domain.clone(),
            relay: relay.clone(),
            unit,
            key: BranchKey::to_remote_key(&batch.key),
            batch_ipc: encoded.batch_ipc,
            metadata: batch.metadata.to_remote(),
            acks,
            admission: None,
        };
        let mut outbound = OutboundRelayBody::new(&batch.batch);
        let prepared = dispatcher
            .prepare_delivery(course, &mut outbound, Some(forwarded), &payload_of)
            .await;
        let PreparedDelivery {
            payload,
            records,
            mut question,
        } = match prepared {
            DeliveryPreparation::Prepared(prepared) => *prepared,
            DeliveryPreparation::Cancelled { unstored } => {
                // Nothing was stored for the owner, so the shares this delivery forwarded end
                // here, and each record keeps only the shares its batch holds, which the batch's
                // next delivery or its failure decides.
                for forwarded in unstored {
                    forwarded.ack_success();
                }
                return self.end_unsent_owner_delivery(
                    domain,
                    relay,
                    unit,
                    &owner_node,
                    branch,
                    batch,
                    channel,
                    source,
                );
            }
            DeliveryPreparation::Failed {
                unstored,
                failure,
                step,
            } => {
                warn!(
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    scope = %BranchScope::from(&batch.key),
                    target_node = %owner_node,
                    error = %format_args!("{failure:#}"),
                    "failed to prepare a relay batch for its owner"
                );
                let reason = format!("{failure:#}");
                for forwarded in unstored {
                    forwarded.ack_success();
                }
                for ack in &batch.acks {
                    ack.no_ack(reason.clone());
                }
                let refusal = match step {
                    PreparationStep::Charge => RelayRefusal::RemoteAcknowledgements,
                    PreparationStep::Encoding => RelayRefusal::RemoteEncoding,
                };
                let cause = failure.change_context(refusal);
                return OwnerDelivery::Failed(RelayRejection::new(batch.clone(), cause));
            }
        };
        let mut remote_acks =
            records.verified("a delivery to its owner keeps the records of the rows it forwards");
        let admission_result = dispatcher
            .dispatch_sliced_relay_payload(
                course,
                payload,
                &mut outbound,
                &mut question,
                Some(&mut remote_acks),
            )
            .await;
        // The owner took the body or the delivery ended, and a wait for the route that replaces a
        // departed owner needs neither the body nor the room of its question.
        drop(outbound);
        drop(question);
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
        let mut handoff_to_swap = false;
        if error.current_context().leaves_rows_unadmitted()
            && !channel.slot.cancellation().is_cancelled()
            && RemoteDispatchError::receiver_left(&error)
        {
            // The owner the route names left the cluster before it was handed these rows, and this
            // node has not installed the route that replaces that owner yet, which failover
            // publishes and every node installs on its own. No run of the owner admitted the rows,
            // so they wait for that route, for a forced-recovery swap to take them over into
            // deferred handoff, or for the owner's return, within the delivery's admission bound,
            // unless this node is stopping. The delivery gives its channel and its dispatch gates
            // back first: the installation of that route, or of any other change, takes them
            // without waiting for this delivery.
            drop(slot);
            drop(permits);
            match dispatcher
                .wait_for_departed_owner(
                    &owner_node,
                    channel,
                    deadline,
                    &self.deferred_owner_deliveries,
                    unit,
                )
                .await
            {
                DepartedOwnerWait::ChannelEnded => {}
                DepartedOwnerWait::HandOffToSwap => handoff_to_swap = true,
                DepartedOwnerWait::OwnerReturned => owner_returned = true,
                DepartedOwnerWait::NodeStopping => {
                    error = error.change_context(RemoteDispatchError::ReceiverLeftWhileStopping {
                        target: owner_node.clone(),
                    });
                }
                DepartedOwnerWait::BoundPassed => {
                    error = error.change_context(RemoteDispatchError::AdmissionTotalTimeout {
                        target: owner_node.clone(),
                        timeout: timing.remote_relay_total_timeout,
                    });
                }
            }
        }
        if error.current_context().leaves_rows_unadmitted()
            && (channel.slot.cancellation().is_cancelled() || owner_returned || handoff_to_swap)
            && !channel.producer_ended()
            && branch.is_live()
        {
            // A route change retired the channel before the owner the delivery had named admitted
            // these rows, a forced-recovery swap armed deferred lost-owner handoff for them, or
            // that owner returned to the cluster it had left before it was handed the rows.
            debug!(
                domain = domain.as_str(),
                relay = relay.as_str(),
                scope = %BranchScope::from(&batch.key),
                named_owner = %owner_node,
                owner_returned,
                handoff_to_swap,
                rows = remaining,
                "relay batch no owner admitted goes to its unit's owner on the current route"
            );
            remote_acks.release_unadmitted();
            if source.can_defer()
                && self.try_defer_for_lost_owner(domain, relay, unit, &owner_node, &unadmitted)
            {
                return OwnerDelivery::Admitted;
            }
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

    /// Ends a delivery whose channel ended before the delivery sent anything on it. While a route
    /// change is being installed for the unit of a live branch, and the producer still lives, the
    /// batch hands off to the swap's deferred queue (if a lost-owner handoff is armed) or goes to
    /// the owner that change installs: the change holds the unit's dispatch gate, so the next
    /// delivery waits for it there. Otherwise the producer, the channel's branch or its relay
    /// ended, and the batch fails.
    #[allow(clippy::too_many_arguments)]
    fn end_unsent_owner_delivery(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        owner_node: &ClusterNodeName,
        branch: &RelayBranchChannels,
        batch: &RelayRecordBatch,
        channel: RelayDeliveryChannel<'_>,
        source: OwnerDeliverySource<'_>,
    ) -> OwnerDelivery {
        if !channel.producer_ended() && branch.is_live() {
            if source.can_defer()
                && self.try_defer_for_lost_owner(domain, relay, unit, owner_node, batch)
            {
                return OwnerDelivery::Admitted;
            }
            if self.dispatch_is_fenced(unit)
                || self
                    .deferred_owner_deliveries
                    .matches_active_handoff(unit, owner_node)
            {
                return OwnerDelivery::Rerouted(Box::new(batch.clone()));
            }
        }
        reject_owner_delivery(batch, channel.cancellation_refusal())
    }
}

impl RemoteDispatcher {
    /// Waits, for a delivery that found `owner` gone from membership before that owner was handed
    /// the delivery's rows, until the delivery can carry on or must end: `channel` ends, a
    /// forced-recovery swap arms deferred handoff for `unit`, membership lists `owner` live again,
    /// this node is stopping, or `deadline`, the delivery's admission bound, passes. A node
    /// already stopping ends the wait at once.
    async fn wait_for_departed_owner(
        &self,
        owner: &ClusterNodeName,
        channel: RelayDeliveryChannel<'_>,
        deadline: nervix_primitives::time::Instant,
        deferred: &DeferredOwnerDeliveries,
        unit: Unit,
    ) -> DepartedOwnerWait {
        nervix_primitives::select! {
            biased;
            () = channel.cancelled() => DepartedOwnerWait::ChannelEnded,
            () = deferred.until_handoff_for(unit, owner) => DepartedOwnerWait::HandOffToSwap,
            () = self.interconnect.target_returned(owner) => DepartedOwnerWait::OwnerReturned,
            () = self.node_stops() => DepartedOwnerWait::NodeStopping,
            () = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::sleep_until(deadline)) => DepartedOwnerWait::BoundPassed,
        }
    }

    /// Resolves once this node is stopping: its intake closed, which never reopens, or the runtime
    /// that owns the intake ended.
    pub(in crate::runtime) async fn node_stops(&self) {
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

/// Fails every record of an owner delivery for `refusal` and gives them back with it, as
/// [`RelayRejection::refused`] does for any dispatch.
fn reject_owner_delivery(batch: &RelayRecordBatch, refusal: RelayRefusal) -> OwnerDelivery {
    OwnerDelivery::Failed(RelayRejection::refused(batch, refusal))
}
