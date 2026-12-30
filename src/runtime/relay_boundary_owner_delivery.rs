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
//!   route names returned to the cluster it had left. The parts such a delivery goes in, in order,
//!   when this node can never hold all of it at once, and that it holds no gate, channel or relay
//!   memory of its own between two of them.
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

use std::ops::Range;

use super::*;
use crate::runtime::{
    relay_batch_delivery::{BatchDelivery, BatchRecords, DeliveryEnd, UndeliveredRows},
    relay_batch_parts::{PartsOut, SentPart},
    relay_channel::RelayDispatchPermit,
    relay_delivery_charge::{DeliveryCourse, PayloadOf},
    relay_slicing::{EncodedRelayBody, OutboundRelayBody},
    remote_dispatch::RemoteDispatchError,
};

/// The producer an owner delivery is made for: its own lifetime when it has one, and its unit's
/// executor, bound to that unit's quiesce scope, which the delivery encodes its body and stores its
/// records through.
#[derive(Clone, Copy)]
pub(in crate::runtime) struct DeliveryProducer<'a> {
    pub(in crate::runtime) lifetime: Option<&'a CancellationToken>,
    pub(in crate::runtime) executor: &'a Executor,
}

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

/// How the unit's owner on this node took the batch in. Its buffer sends no batch on to another
/// owner.
impl From<RelayDispatchResult> for OwnerDelivery {
    fn from(taken: RelayDispatchResult) -> Self {
        match taken {
            Ok(()) => Self::Admitted,
            Err(rejection) => Self::Failed(rejection),
        }
    }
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
        executor: &'token Executor,
    },
    /// Another node delivered the batch to the relay's owner here, and the relay accepted it; a
    /// route change moved the owner before this node's buffer took it in. No producer here can end
    /// the delivery's waits.
    Accepted { executor: &'token Executor },
    /// The relay's own deferred-handoff drainer delivering a batch that a forced-recovery swap
    /// handed off while the previous owner was gone. Passes gates as [`OwnerEntry::Accepted`] and
    /// never appends a duplicate copy onto the back of the deferred queue.
    Deferred { executor: &'token Executor },
}

impl<'token> OwnerDeliverySource<'token> {
    /// How the batch passes the relay's gates on this node.
    fn entry(self) -> OwnerEntry {
        match self {
            Self::Producer { .. } => OwnerEntry::Produced,
            Self::Accepted { .. } | Self::Deferred { .. } => OwnerEntry::Accepted,
        }
    }

    /// The producer lifetime that also ends the delivery's waits, when the batch has one.
    fn producer_lifetime(self) -> Option<&'token CancellationToken> {
        match self {
            Self::Producer { lifetime, .. } => lifetime,
            Self::Accepted { .. } | Self::Deferred { .. } => None,
        }
    }

    /// The executor the delivery reserves its body, records and question through.
    fn executor(self) -> &'token Executor {
        match self {
            Self::Producer { executor, .. }
            | Self::Accepted { executor }
            | Self::Deferred { executor } => executor,
        }
    }

    /// Whether this delivery may hand unadmitted rows over to [`DeferredOwnerDeliveries`] during
    /// an active forced-recovery swap (every caller except the drainer itself).
    fn can_defer(self) -> bool {
        !matches!(self, Self::Deferred { .. })
    }

    /// What `wait` resolves to, or `None` when the producer of the batch ends first.
    async fn while_producer_lives<T>(
        self,
        wait: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        match self.producer_lifetime() {
            Some(lifetime) => lifetime.run_until_cancelled(wait).await,
            None => Some(wait.await),
        }
    }
}

/// What every part of one delivery to an owner on another node shares: the unit its batch belongs
/// to, the channels of its branch incarnation and where it comes from. The owner is not among
/// them, since a route change can move the unit between two parts.
#[derive(Clone, Copy)]
pub(super) struct OwnerDeliveryRoute<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    pub(super) unit: Unit,
    pub(super) branch: &'a RelayBranchChannels,
    pub(super) source: OwnerDeliverySource<'a>,
}

impl OwnerDeliveryRoute<'_> {
    /// What a delivery of rows of `batch`, a batch or a part of one, carries to the owner `owner`
    /// names.
    fn payload_of(
        &self,
        batch: &RelayRecordBatch,
        owner: &RelayUnitOwner,
        timing: nervix_models::RemoteAckTiming,
    ) -> impl Fn(
        Range<usize>,
        EncodedRelayBody,
        Vec<Option<RemoteAckRegistration>>,
        RelayDelivery,
    ) -> RelayPayload
    + Send
    + Sync {
        move |rows, encoded, acks, delivery| RelayPayload {
            ack_timing: timing,
            decoded_bytes: encoded.decoded_bytes,
            delivery,
            // The owner can still be installing the change this route came from. The revision tells
            // it to hold the rows until it has, rather than to refuse them.
            route: RelayPayloadRoute::Ingress {
                installed_by: owner.installed_by,
            },
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit: self.unit,
            branch: payload_branch(batch),
            key: BranchKey::to_remote_key(&batch.key),
            batch_ipc: encoded.batch_ipc,
            metadata: batch.metadata.slice(rows.start, rows.len()).to_remote(),
            acks,
            admission: None,
        }
    }

    /// Fails the rows of `batch`, which could not be made ready for `owner_node`.
    fn fail_unprepared(
        &self,
        batch: &RelayRecordBatch,
        owner_node: &ClusterNodeName,
        failure: Report<RemoteDispatchError>,
        refusal: RelayRefusal,
    ) -> OwnerDelivery {
        warn!(
            domain = self.domain.as_str(),
            relay = self.relay.as_str(),
            scope = %BranchScope::from(&batch.key),
            target_node = %owner_node,
            error = %format_args!("{failure:#}"),
            "failed to prepare a relay batch for its owner"
        );
        OwnerDelivery::Failed(RelayRejection::undelivered(batch.clone(), failure, refusal))
    }

    /// Fails the rows of `batch`, what is left of a batch in parts, whose wait for the parts before
    /// them ended with `unanswered`.
    fn fail_waiting(
        &self,
        batch: &RelayRecordBatch,
        unanswered: Report<RemoteDispatchError>,
    ) -> OwnerDelivery {
        warn!(
            domain = self.domain.as_str(),
            relay = self.relay.as_str(),
            scope = %BranchScope::from(&batch.key),
            rows = batch.acks.len(),
            error = %format_args!("{unanswered:#}"),
            "failed the rest of a relay batch that goes to its owner in parts"
        );
        OwnerDelivery::Failed(RelayRejection::undelivered(
            batch.clone(),
            unanswered,
            RelayRefusal::RemoteAcknowledgements,
        ))
    }
}

/// How delivering a batch, or the first part of it, to the owner of its unit ended.
enum OwnerRound {
    /// The whole delivery ended with it.
    Ended(OwnerDelivery),
    /// The owner admitted the first `rows` rows of the batch, which this node can never hold whole,
    /// and `part` is what it still has to answer of them. The rows after them go next.
    PartAdmitted { rows: usize, part: SentPart },
}

/// How sending rows to their owner ended.
enum OwnerSend {
    /// The owner admitted every row.
    Admitted(BatchRecords),
    /// The delivery's channel or its producer ended after the owner admitted the first `admitted`
    /// rows, and before anything more was sent.
    Cancelled { admitted: usize },
    /// The rows after the first `admitted`, which the owner admitted, could not take their charge
    /// or be encoded, so they were not sent.
    Unprepared {
        admitted: usize,
        failure: Report<RemoteDispatchError>,
        refusal: RelayRefusal,
    },
    /// The owner did not admit every row it was sent.
    Refused(RefusedOwnerSend),
}

/// A send whose owner did not admit every row it was sent, with the records of the sent rows, which
/// count the first of them, those the owner did admit.
struct RefusedOwnerSend {
    error: Report<RemoteDispatchError>,
    records: BatchRecords,
}

/// What a delivery holds of its route while it sends: its turn on the channel and the permits of
/// the relay's gates.
struct HeldOwnerRoute<'a> {
    _slot: nervix_primitives::sync::MutexGuard<'a, ()>,
    _permits: OwnerEntryPermits<'a>,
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

    /// Whether this node owns `unit` under the installed owner routes.
    pub(super) fn is_owned_locally(&self, unit: Unit) -> bool {
        self.is_owned_by(
            self.remote_dispatcher
                .as_deref()
                .map(RemoteDispatcher::local_node_id),
            unit,
        )
    }

    /// Admits a deferred swap-handoff batch to this node's owner buffer of `unit` using
    /// [`OwnerEntry::Accepted`]. Unlike [`Self::enqueue_owner_batch_as`], if a concurrent swap
    /// moved `unit` off this node while this call waited at the relay's gates, it returns
    /// [`DeferredLocalAdmission::MovedElsewhere`] without refusing the batch's acknowledgements so
    /// the drainer forwards it to the new remote owner.
    pub(super) async fn enqueue_deferred_owner_batch(
        &self,
        batch: &RelayRecordBatch,
        unit: Unit,
    ) -> DeferredLocalAdmission {
        loop {
            nervix_primitives::task::consume_budget().await;
            let full = {
                let dispatch_gate = self.fanout.dispatch_gate();
                let _permits = self
                    .pass_owner_gates(&dispatch_gate, unit, &batch.key, OwnerEntry::Accepted)
                    .await;
                let Some(buffer) = self.fanout.owner_buffer(unit) else {
                    if self.is_dropped() {
                        return DeferredLocalAdmission::Dropped;
                    }
                    if !self.is_owned_locally(unit) {
                        return DeferredLocalAdmission::MovedElsewhere;
                    }
                    let _rejection =
                        RelayRejection::refused(batch, RelayRefusal::OwnerBufferUnavailable);
                    return DeferredLocalAdmission::Failed;
                };
                let admission = RelayOwnerAdmission::new(self.transit_for_unit(unit).clone());
                let held_messages = self.fanout.held_messages();
                held_messages.claim_borrowed(batch);
                let held_bytes = batch.held_bytes();
                match buffer.batches.publication().try_broadcast_with(|| {
                    let mut held = batch.attached();
                    held.claimed = true;
                    held.relay_hold = RelayHeldMessages::admit_local(
                        held_messages,
                        held.message_count(),
                        held_bytes,
                    );
                    held
                }) {
                    Ok(_departures) => {
                        admission.accept();
                        buffer.observe_length();
                        return DeferredLocalAdmission::Admitted;
                    }
                    Err(RelayTryBroadcast::Full) => buffer,
                    Err(RelayTryBroadcast::Closed(closed)) => {
                        if self.is_dropped() {
                            closed.batch.ack_success();
                            return DeferredLocalAdmission::Dropped;
                        }
                        if !self.is_owned_locally(unit) {
                            closed.batch.ack_success();
                            return DeferredLocalAdmission::MovedElsewhere;
                        }
                        let _rejection = RelayRejection::returned(
                            batch,
                            &closed.batch,
                            RelayRefusal::OwnerBufferUnavailable,
                        );
                        return DeferredLocalAdmission::Failed;
                    }
                }
            };
            full.batches.publication().wait_for_room().await;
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
    ///
    /// Of a batch that goes in parts it reports the rows the owner admitted as well, until the last
    /// part is through, see [`Self::deliver_to_owner`].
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
        executor: &Executor,
    ) -> OwnerDelivery {
        let branch = self.channels.bind_relay(&batch.key, unit);
        let producer = DeliveryProducer {
            lifetime: None,
            executor,
        };
        self.dispatch_to_owner_through(domain, relay, unit, batch, &branch, producer)
            .await
    }

    /// `executor`, counting for the relay: the delivery of rows the relay itself has, which no
    /// producer and no owner task here sends, reserves through it. It admits as `executor` does. A
    /// delivery that needs it resolves it once.
    pub(in crate::runtime) fn executor_for_relay(&self, executor: &Executor) -> Executor {
        executor.counting_for(self.fanout.held_messages().memory())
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
        executor: &Executor,
    ) -> OwnerDelivery {
        let branch = self.channels.bind_relay(&batch.key, unit);
        let route = OwnerDeliveryRoute {
            domain,
            relay,
            unit,
            branch: &branch,
            source: OwnerDeliverySource::Accepted { executor },
        };
        self.deliver_to_owner(route, batch).await
    }

    /// Delivers `batch` to the owner of `unit` on another node through the channels of the branch
    /// incarnation `branch`, as [`Self::dispatch_to_owner`] does, for `producer`: within its own
    /// lifetime when it has one, encoding the body and storing the records through its executor.
    pub(super) async fn dispatch_to_owner_through(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        branch: &RelayBranchChannels,
        producer: DeliveryProducer<'_>,
    ) -> OwnerDelivery {
        let route = OwnerDeliveryRoute {
            domain,
            relay,
            unit,
            branch,
            source: OwnerDeliverySource::Producer {
                lifetime: producer.lifetime,
                executor: producer.executor,
            },
        };
        self.deliver_to_owner(route, batch).await
    }

    /// Delivers `batch` along `route`: whole, or in parts to its end when this node can never hold
    /// all of it at once, since the records of its rows take more than its relay memory leaves
    /// beside what is sent.
    ///
    /// Each part passes the gates, reads the unit's owner and takes its turn on the channel anew,
    /// and stores the records of its own rows only. Two parts are out at once, and the next one goes
    /// once the last row of either was answered, see [`PartsOut`], so a batch in parts never keeps
    /// more of the relay memory than the records of two parts take. Until then the delivery holds no
    /// gate, no channel and no other relay memory. A route change passes it between two parts, and
    /// the rows after them go to the owner that change names.
    ///
    /// The rows after the parts wait for as long as rows of those are answered. Once none was for
    /// as long as a delivery may take, they fail, and the owner goes on answering for the rows it
    /// admitted.
    ///
    /// Every row of `batch` is reported alive to its source until the delivery ends, those the owner
    /// admitted with an earlier part included. The owner reports a row only until it answers it,
    /// and whoever handed `batch` over keeps a share of every row until the last one is through. So
    /// the source of a row the owner answered early would hear nothing more meanwhile, and would
    /// send the row again.
    async fn deliver_to_owner(
        &self,
        route: OwnerDeliveryRoute<'_>,
        batch: &RelayRecordBatch,
    ) -> OwnerDelivery {
        // The delivery stays where it is and is only lent, since whoever takes a future by value
        // keeps its state twice, and this one keeps a whole delivery's.
        let delivery = std::pin::pin!(self.deliver_rounds_to_owner(route, batch));
        self.remote_ack_timing
            .keep_alive_while_pending(batch, delivery)
            .await
    }

    /// Delivers `batch` as [`Self::deliver_to_owner`] says, round by round, and reports none of its
    /// rows.
    pub(super) async fn deliver_rounds_to_owner(
        &self,
        route: OwnerDeliveryRoute<'_>,
        batch: &RelayRecordBatch,
    ) -> OwnerDelivery {
        if route.source.can_defer() {
            // Wait outside the relay's gates for any earlier deferred batches of this branch to
            // drain (or for a retry swap to arm handoff on this unit) so post-swap batches never
            // overtake handed-off ones and never block a swap's gate fence.
            let drained = self
                .deferred_owner_deliveries
                .wait_until_drained_or_handoff(route.unit, &batch.key);
            if route.source.while_producer_lives(drained).await.is_none() {
                return reject_owner_delivery(batch, RelayRefusal::ProducerLifetimeEnded);
            }
        }
        let send = RelayOwnerSend::begin(self.transit_for_unit(route.unit));
        let mut rest: Option<RelayRecordBatch> = None;
        let mut out: Option<PartsOut> = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let pending = rest.as_ref().unwrap_or(batch);
            // Rows on their way to the relay's owner on another node wait for that owner to take
            // them, through every gate, encoding and attempt, until the delivery ends.
            let waiting = self.fanout.held_messages().wait_for_room(pending);
            let round = self.deliver_owner_round(route, pending, out.as_mut()).await;
            drop(waiting);
            match round {
                OwnerRound::Ended(delivery) => return delivery,
                OwnerRound::PartAdmitted { rows, part } => {
                    send.part_ended();
                    let after = match rest {
                        Some(pending) => pending.cut_after(rows).rest,
                        None => batch.after(rows),
                    };
                    rest = Some(after);
                    out.get_or_insert_default().add(part);
                }
            }
        }
    }

    /// Delivers `batch` to the owner its unit has now, or the first part of it when this node can
    /// never hold all of it at once. `earlier` are the parts before these rows when they are what is
    /// left of a batch in parts: the round first waits until those parts let the rows go.
    async fn deliver_owner_round(
        &self,
        route: OwnerDeliveryRoute<'_>,
        batch: &RelayRecordBatch,
        earlier: Option<&mut PartsOut>,
    ) -> OwnerRound {
        let OwnerDeliveryRoute {
            unit,
            branch,
            source,
            ..
        } = route;
        let in_parts = earlier.is_some();
        if source.entry() == OwnerEntry::Produced
            && !in_parts
            && self.try_defer_for_planned_move(route.domain, route.relay, unit, batch)
        {
            return OwnerRound::Ended(OwnerDelivery::Admitted);
        }
        let dispatch_gate = self.fanout.dispatch_gate();
        let ready = async {
            if let Some(parts) = earlier {
                let bound = self.remote_ack_timing.load().remote_relay_total_timeout;
                parts.until_next_may_go(bound).await?;
            }
            let permits = self
                .pass_owner_gates(&dispatch_gate, unit, &batch.key, source.entry())
                .await;
            Ok(permits)
        };
        let permits = match source.while_producer_lives(ready).await {
            Some(Ok(permits)) => permits,
            Some(Err(unanswered)) => {
                return OwnerRound::Ended(route.fail_waiting(batch, unanswered));
            }
            None => {
                return OwnerRound::Ended(reject_owner_delivery(
                    batch,
                    RelayRefusal::ProducerLifetimeEnded,
                ));
            }
        };
        let Some(owner) = self.owner_of(unit) else {
            return OwnerRound::Ended(reject_owner_delivery(batch, RelayRefusal::OwnerUnavailable));
        };
        let Some(dispatcher) = &self.remote_dispatcher else {
            return OwnerRound::Ended(reject_owner_delivery(
                batch,
                RelayRefusal::OwnerDispatcherUnavailable,
            ));
        };
        if owner.node == *dispatcher.local_node_id() {
            // A route change that the gates held this delivery back for moved the unit to this
            // node. Its owner buffer here takes the batch.
            return OwnerRound::Ended(OwnerDelivery::Rerouted(Box::new(batch.clone())));
        }
        if self
            .deferred_owner_deliveries
            .matches_active_handoff(unit, &owner.node)
        {
            // A forced-recovery swap on this node is replacing `owner.node`. Hand the batch to
            // this relay's deferred queue without attempting to contact the departed owner so the
            // producer unblocks immediately and the swap can finish and publish the new owner.
            if source.can_defer()
                && self.try_defer_for_lost_owner(
                    route.domain,
                    route.relay,
                    unit,
                    &owner.node,
                    batch,
                )
            {
                return OwnerRound::Ended(OwnerDelivery::Admitted);
            }
            return OwnerRound::Ended(OwnerDelivery::Rerouted(Box::new(batch.clone())));
        }
        if source.entry() == OwnerEntry::Produced
            && !in_parts
            && self.deferred_owner_deliveries.has_batch_for(&batch.key)
        {
            if self.try_defer_for_planned_move(route.domain, route.relay, unit, batch) {
                return OwnerRound::Ended(OwnerDelivery::Admitted);
            }
            if !self.deferred_owner_deliveries.has_active_handoff(unit) {
                drop(permits);
                let drained = self
                    .deferred_owner_deliveries
                    .wait_until_drained_or_handoff(unit, &batch.key);
                if source.while_producer_lives(drained).await.is_none() {
                    return OwnerRound::Ended(reject_owner_delivery(
                        batch,
                        RelayRefusal::ProducerLifetimeEnded,
                    ));
                }
                return OwnerRound::Ended(OwnerDelivery::Rerouted(Box::new(batch.clone())));
            }
        }
        // The channel is taken under the gates, so it belongs to the route the owner above was
        // read from, including a route change the gates held this delivery back for.
        let ingress_slot = branch.ingress();
        let channel =
            RelayDeliveryChannel::new(&ingress_slot, source.producer_lifetime(), source.executor());
        let Some(slot) = channel
            .while_producer_lives(channel.slot.lock_for_delivery())
            .await
            .flatten()
        else {
            return OwnerRound::Ended(self.end_unsent_owner_delivery(
                route,
                &owner.node,
                batch,
                channel,
            ));
        };
        let held = HeldOwnerRoute {
            _slot: slot,
            _permits: permits,
        };
        let timing = dispatcher.registry.timing();
        let deadline = dispatcher.delivery_deadline(timing);
        let whole = !in_parts
            && dispatcher
                .delivers_whole(
                    &owner.node,
                    &OutboundRelayBody::new(&batch.batch),
                    &batch.acks,
                    &route.payload_of(batch, &owner, timing),
                )
                .await;
        let rows = if whole {
            batch.acks.len()
        } else {
            dispatcher.rows_in_a_part([&owner.node])
        };
        let course = DeliveryCourse {
            node: &owner.node,
            channel,
            deadline,
            timing,
            parts_memory: (!whole).then(|| dispatcher.interconnect.relay_parts_memory()),
        };
        let part = if rows < batch.acks.len() {
            debug!(
                domain = route.domain.as_str(),
                relay = route.relay.as_str(),
                scope = %BranchScope::from(&batch.key),
                target_node = %owner.node,
                rows,
                of_rows = batch.acks.len(),
                "relay batch goes to its owner in parts, as this node can never hold all of it at \
                 once"
            );
            Some(
                batch
                    .slice(0, rows)
                    .verified("the part is a prefix of this batch"),
            )
        } else {
            None
        };
        let sent = part.as_ref().unwrap_or(batch);
        let payload_of = route.payload_of(sent, &owner, timing);
        // The rows the owner admitted are its own to answer for, so only those after them fail or
        // go elsewhere.
        let rows_after = |admitted: usize| (admitted > 0).then(|| batch.after(admitted));
        let records = match dispatcher.send_to_owner(course, sent, &payload_of).await {
            OwnerSend::Admitted(records) => records,
            OwnerSend::Cancelled { admitted } => {
                let after = rows_after(admitted);
                let unsent = after.as_ref().unwrap_or(batch);
                return OwnerRound::Ended(self.end_unsent_owner_delivery(
                    route,
                    &owner.node,
                    unsent,
                    channel,
                ));
            }
            OwnerSend::Unprepared {
                admitted,
                failure,
                refusal,
            } => {
                let after = rows_after(admitted);
                let unsent = after.as_ref().unwrap_or(batch);
                return OwnerRound::Ended(route.fail_unprepared(
                    unsent,
                    &owner.node,
                    failure,
                    refusal,
                ));
            }
            OwnerSend::Refused(refused) => {
                return OwnerRound::Ended(
                    dispatcher
                        .settle_refused_send(self, route, batch, course, refused, held)
                        .await,
                );
            }
        };
        if part.is_none() {
            return OwnerRound::Ended(OwnerDelivery::Admitted);
        }
        let mut part = SentPart::default();
        for records in records.returns() {
            part.add(&dispatcher.registry, &owner.node, records);
        }
        OwnerRound::PartAdmitted { rows, part }
    }

    /// Ends a delivery whose channel ended before the delivery sent the rows of `batch` on it. While
    /// a route change is being installed for the unit of a live branch, and the producer still
    /// lives, the rows hand off to the swap's deferred queue (if a lost-owner handoff is armed) or
    /// go to the owner that change installs: the change holds the unit's dispatch gate, so the next
    /// delivery waits for it there. Otherwise the producer, the channel's branch or its relay ended,
    /// and the rows fail.
    fn end_unsent_owner_delivery(
        &self,
        route: OwnerDeliveryRoute<'_>,
        owner_node: &ClusterNodeName,
        batch: &RelayRecordBatch,
        channel: RelayDeliveryChannel<'_>,
    ) -> OwnerDelivery {
        if !channel.producer_ended() && route.branch.is_live() {
            if route.source.can_defer()
                && self.try_defer_for_lost_owner(
                    route.domain,
                    route.relay,
                    route.unit,
                    owner_node,
                    batch,
                )
            {
                return OwnerDelivery::Admitted;
            }
            if self.dispatch_is_fenced(route.unit)
                || self
                    .deferred_owner_deliveries
                    .matches_active_handoff(route.unit, owner_node)
            {
                return OwnerDelivery::Rerouted(Box::new(batch.clone()));
            }
        }
        reject_owner_delivery(batch, channel.cancellation_refusal())
    }
}

impl RemoteDispatcher {
    /// Sends `rows` along `course` and forwards their acknowledgements to the owner.
    ///
    /// Each delivery of them takes everything it holds of this node's relay memory as one charge:
    /// its body, the records of its rows and its question to the owner. No step after that waits
    /// for relay memory, so an owner that holds a delivery back is asked again without the delivery
    /// waiting behind others that wait for memory. The body and the room of the question go back as
    /// the send ends, whatever its rows wait for next.
    async fn send_to_owner(
        &self,
        course: DeliveryCourse<'_>,
        rows: &RelayRecordBatch,
        payload_of: &PayloadOf<'_>,
    ) -> OwnerSend {
        let forwarded = rows.acks.iter().map(Self::forwarded_ack).collect();
        let mut outbound = OutboundRelayBody::new(&rows.batch);
        let delivery = self
            .deliver_batch(course, &mut outbound, Some(forwarded), payload_of)
            .await;
        let UndeliveredRows {
            records,
            unstored,
            end,
        } = match delivery {
            BatchDelivery::Admitted(records) => return OwnerSend::Admitted(records),
            BatchDelivery::Ended(undelivered) => *undelivered,
        };
        // Nothing was stored for these rows, so the shares this delivery forwarded of them end
        // here, and each record keeps only the shares its batch holds, which the batch's next
        // delivery or its failure decides.
        for forwarded in unstored {
            forwarded.ack_success();
        }
        match end {
            DeliveryEnd::Cancelled => OwnerSend::Cancelled {
                admitted: records.admitted_rows(),
            },
            DeliveryEnd::Unprepared { failure, step } => OwnerSend::Unprepared {
                admitted: records.admitted_rows(),
                failure,
                refusal: step.refusal(),
            },
            DeliveryEnd::Refused(error) => OwnerSend::Refused(RefusedOwnerSend { error, records }),
        }
    }

    /// Ends the delivery of `batch` along `route`, whose send along `course` ended before the owner
    /// admitted every row of it. The rows it did not admit fail, or go on to the unit's owner on
    /// its current route (or hand off to the relay's services if a forced-recovery swap is
    /// replacing a departed owner). `held` is what the delivery still holds of the route it was
    /// sent on.
    async fn settle_refused_send(
        &self,
        services: &RelayBoundaryServices,
        route: OwnerDeliveryRoute<'_>,
        batch: &RelayRecordBatch,
        course: DeliveryCourse<'_>,
        refused: RefusedOwnerSend,
        held: HeldOwnerRoute<'_>,
    ) -> OwnerDelivery {
        let RefusedOwnerSend { mut error, records } = refused;
        let DeliveryCourse {
            node: owner_node,
            channel,
            deadline,
            timing,
            ..
        } = course;
        let admitted = records.admitted_rows();
        let unadmitted = Box::new(batch.after(admitted));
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
            drop(held);
            match self
                .wait_for_departed_owner(
                    owner_node,
                    channel,
                    deadline,
                    &services.deferred_owner_deliveries,
                    route.unit,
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
            && route.branch.is_live()
        {
            // A route change retired the channel before the owner the delivery had named admitted
            // these rows, a forced-recovery swap armed deferred lost-owner handoff for them, or
            // that owner returned to the cluster it had left before it was handed the rows.
            debug!(
                domain = route.domain.as_str(),
                relay = route.relay.as_str(),
                scope = %BranchScope::from(&batch.key),
                named_owner = %owner_node,
                owner_returned,
                handoff_to_swap,
                rows = unadmitted.acks.len(),
                "relay batch no owner admitted goes to its unit's owner on the current route"
            );
            records.release_unadmitted();
            if route.source.can_defer()
                && services.try_defer_for_lost_owner(
                    route.domain,
                    route.relay,
                    route.unit,
                    owner_node,
                    &unadmitted,
                )
            {
                return OwnerDelivery::Admitted;
            }
            return OwnerDelivery::Rerouted(unadmitted);
        }
        warn!(
            domain = route.domain.as_str(),
            relay = route.relay.as_str(),
            scope = %BranchScope::from(&batch.key),
            target_node = %owner_node,
            error = %format_args!("{error:#}"),
            "failed to admit relay batch on its owner"
        );
        let reason = format!("{error:#}");
        records.clear_unadmitted(self);
        for ack in batch.acks[admitted..].iter() {
            ack.no_ack(reason.clone());
        }
        let cause = error.change_context(RelayRefusal::RemoteAdmission);
        OwnerDelivery::Failed(RelayRejection::new(*unadmitted, cause))
    }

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

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    /// Almost every task of the data plane holds such a delivery for what it hands on, so keeping
    /// the batch's records alive while the delivery waits takes no room for a second copy of it.
    #[nervix_primitives::test]
    async fn a_delivery_to_the_relay_owner_is_stored_once() {
        let services = test_relay_boundary_services();
        let batch = quiesce_test_batch();
        let domain = domain("default");
        let relay = named::<RelayName>("orders");
        let branch = services.channels.bind_relay(&batch.key, Unit::SINGLE);
        let executor = Executor::default();

        let delivery = size_of_val(&services.deliver_to_owner(
            OwnerDeliveryRoute {
                domain: &domain,
                relay: &relay,
                unit: Unit::SINGLE,
                branch: &branch,
                source: OwnerDeliverySource::Accepted {
                    executor: &executor,
                },
            },
            &batch,
        ));
        let produced = size_of_val(&services.dispatch_to_owner_through(
            &domain,
            &relay,
            Unit::SINGLE,
            &batch,
            &branch,
            DeliveryProducer {
                lifetime: None,
                executor: &executor,
            },
        ));
        assert!(
            produced < 2 * delivery,
            "a delivery of {delivery} bytes takes {produced} bytes while a producer's records are \
             kept alive"
        );
        let accepted = size_of_val(&services.forward_accepted_to_owner(
            &domain,
            &relay,
            &batch,
            Unit::SINGLE,
            &executor,
        ));
        assert!(
            accepted < 2 * delivery,
            "a delivery of {delivery} bytes takes {accepted} bytes while accepted records are \
             kept alive"
        );
    }
}
