//! Delivery of a relay batch to the owner of its relay unit on another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** One owner delivery of a batch a producer here made (or that a swap handoff deferred),
//!   from its turn on the branch's channel through the relay's gates and parts slicing to its
//!   admission, and how it ends: admitted, deferred to a swap handoff, failed, or carried on to the
//!   unit's owner on its current route, after a route change replaced the one it was sent on, the
//!   owner that route names returned to the cluster it had left, or a later revision confirmed that
//!   route for an owner that had given the batch back.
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

use std::ops::Range;

use nervix_interconnect::{RelayDelivery, RelayPayload, RelayPayloadRoute};

use super::*;
use crate::{
    metrics::SenderWait,
    runtime::{
        relay_batch_delivery::{BatchDelivery, BatchRecords, DeliveryEnd, UndeliveredRows},
        relay_batch_parts::{PartsOut, SentPart},
        relay_delivery_charge::{DeliveryCourse, PayloadOf},
        relay_part::RelayPart,
        relay_sending::{Departure, Sending},
        relay_slicing::{EncodedRelayBody, OutboundRelayBody},
        relay_transit::RelayOwnerSend,
        relay_unit::{OwnerRoute, RelayUnit},
        remote_dispatch::RemoteDispatchError,
    },
};

/// How a delivery of a batch to the owner of its relay unit on another node ended.
#[derive(Debug)]
pub(in crate::runtime) enum OwnerDelivery {
    /// The owner admitted every row of the batch (or a swap handoff took custody of the
    /// unadmitted suffix).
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
    /// none, and the node's save would wait for it without end.
    NodeStopping,
    /// The delivery's admission bound passed first.
    BoundPassed,
}

/// What ended the wait of an owner delivery whose owner left the cluster before any send reached
/// that owner.
enum DepartedOwnerWait {
    ChannelEnded,
    HandOffToSwap,
    OwnerReturned,
    NodeStopping,
    BoundPassed,
}

/// How delivering a batch, or the first part of it, to the owner of its unit ended.
enum OwnerRound {
    Ended(OwnerDelivery),
    PartAdmitted { rows: usize, part: SentPart },
}

/// How sending rows to their owner ended.
enum OwnerSend {
    Admitted(BatchRecords),
    Cancelled {
        admitted: usize,
    },
    Unprepared {
        admitted: usize,
        failure: Report<RemoteDispatchError>,
        refusal: RelayRefusal,
    },
    Refused(RefusedOwnerSend),
}

struct RefusedOwnerSend {
    error: Report<RemoteDispatchError>,
    records: BatchRecords,
}

/// A delivery's turn on its channel, past every gate before the relay. The delivery keeps it until it
/// ends, so the branch's batches reach their owner in the order in which their senders got here.
struct OwnerTurn<'slot> {
    _turn: nervix_primitives::sync::MutexGuard<'slot, ()>,
    /// Whether the delivery had to wait for the turn or at a gate.
    waited: bool,
}

#[derive(Clone, Copy)]
struct OwnerDeliveryContext<'a> {
    runtime: &'a Runtime,
    domain: &'a DomainName,
    relay: &'a RelayName,
    part: &'a RelayPart,
    executor: &'a Executor,
    producer: Option<&'a CancellationToken>,
    departure: Option<&'a Departure>,
    can_defer: bool,
}

impl OwnerDeliveryContext<'_> {
    async fn while_producer_lives<T>(
        self,
        wait: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        match self.producer {
            Some(lifetime) => lifetime.run_until_cancelled(wait).await,
            None => Some(wait.await),
        }
    }

    fn announce_departure(self) {
        if let Some(departure) = self.departure {
            departure.announce();
        }
    }

    /// Counts the delivery's sender among those that wait for the relay on this node, until what
    /// this gives back is dropped.
    fn begin_to_wait(self) -> SenderWait {
        self.runtime
            .begin_relay_wait(self.domain, self.relay, self.part.unit())
    }

    /// Takes the delivery's turn on `channel` and waits until no gate holds `batch` back, or gives
    /// nothing once the channel ended. A closed gate starts no delivery.
    async fn take_turn<'slot>(
        self,
        batch: &RelayRecordBatch,
        channel: RelayDeliveryChannel<'slot>,
    ) -> Option<OwnerTurn<'slot>> {
        if channel.is_cancelled() {
            return None;
        }
        let mut waiting = None;
        let turn = match channel.slot.try_lock_for_delivery() {
            Some(turn) => turn,
            None => {
                waiting = Some(self.begin_to_wait());
                channel
                    .while_producer_lives(channel.slot.lock_for_delivery())
                    .await
                    .flatten()?
            }
        };
        let unit = self.part.unit();
        let branch = self.part.fingerprint_of(batch);
        if unit.try_pass_gates(branch).is_err() {
            waiting.get_or_insert_with(|| self.begin_to_wait());
            nervix_primitives::select! {
                biased;
                () = channel.cancelled() => return None,
                () = unit.wait_for_open_gates(branch) => {}
            }
        } else if channel.is_cancelled() {
            return None;
        }
        Some(OwnerTurn {
            _turn: turn,
            waited: waiting.is_some(),
        })
    }

    fn payload_of<'a>(
        &'a self,
        batch: &'a RelayRecordBatch,
        followed: Option<u64>,
        timing: nervix_models::RemoteAckTiming,
    ) -> impl Fn(
        Range<usize>,
        EncodedRelayBody,
        Vec<Option<RemoteAckRegistration>>,
        RelayDelivery,
    ) -> RelayPayload
    + Send
    + Sync
    + 'a {
        let unit = self.part.unit().unit();
        move |rows, encoded, acks, delivery| RelayPayload {
            ack_timing: timing,
            decoded_bytes: encoded.decoded_bytes,
            delivery,
            route: RelayPayloadRoute::Ingress {
                installed_by: followed,
            },
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit,
            branch: payload_branch(batch),
            key: BranchKey::to_remote_key(&batch.key),
            batch_ipc: encoded.batch_ipc,
            metadata: batch.metadata.slice(rows.start, rows.len()).to_remote(),
            acks,
            admission: None,
        }
    }

    fn fail_unprepared(
        self,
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

    fn fail_waiting(
        self,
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

impl RelayBoundaryServices {
    /// Delivers a producer's batch to the owner that `way` names on another node.
    ///
    /// The delivery waits for its channel, the relay's gates, what its sends need on this node, a
    /// grant, the owner's admission, the answers to one part of the batch before it asks for the
    /// next, and the route that replaces an owner that left the cluster before it took the delivery.
    /// Its [sender](Self::send) reports the batch's records alive to their sources meanwhile.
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
        way: &StdArc<OwnerRoute>,
    ) -> OwnerDelivery {
        let context = OwnerDeliveryContext {
            runtime: sending.runtime,
            domain: sending.domain,
            relay: sending.relay,
            part: sending.part,
            executor: sending.executor,
            producer: sending.producer,
            departure: sending.departure,
            can_defer: true,
        };
        self.deliver_rounds_to_owner(context, sending.batch, Some(way))
            .await
    }

    /// `executor`, counting for the relay: the delivery of rows the relay itself has, which no
    /// producer and no owner task here sends, reserves through it. It admits as `executor` does. A
    /// delivery that needs it resolves it once.
    pub(in crate::runtime) fn executor_for_relay(&self, executor: &Executor) -> Executor {
        executor.counting_for(self.fanout.held_messages().memory())
    }

    /// Delivers a deferred swap-handoff batch to its unit's current remote owner without adding a
    /// nested keepalive loop (the drainer already keeps the entire queue alive) and without
    /// re-deferring onto the back of the queue.
    pub(super) async fn deliver_deferred_to_owner(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        executor: &Executor,
    ) -> OwnerDelivery {
        let part = match self.bind_part(&batch.key, None) {
            Ok(part) => part,
            Err(cause) => {
                return OwnerDelivery::Failed(RelayRejection::unplaced(batch, cause));
            }
        };
        if part.part().unit().unit() != unit {
            return OwnerDelivery::Rerouted(Box::new(batch.clone()));
        }
        let context = OwnerDeliveryContext {
            runtime,
            domain,
            relay,
            part: part.part(),
            executor,
            producer: None,
            departure: None,
            can_defer: false,
        };
        self.deliver_rounds_to_owner(context, batch, None).await
    }

    async fn deliver_rounds_to_owner(
        &self,
        context: OwnerDeliveryContext<'_>,
        batch: &RelayRecordBatch,
        initial_way: Option<&StdArc<OwnerRoute>>,
    ) -> OwnerDelivery {
        let send = RelayOwnerSend::begin(context.part.unit().transit());
        let mut rest: Option<RelayRecordBatch> = None;
        let mut out: Option<PartsOut> = None;
        let mut first_way = initial_way;
        loop {
            nervix_primitives::task::consume_budget().await;
            let pending = rest.as_ref().unwrap_or(batch);
            // A batch on its way to the relay's owner on another node waits for that owner to take
            // it, through every gate, encoding and attempt, until the delivery ends.
            let waiting = context
                .part
                .unit()
                .relay()
                .held_messages()
                .wait_for_room(pending);
            let round = self
                .deliver_owner_round(context, pending, first_way.take(), out.as_mut())
                .await;
            drop(waiting);
            match round {
                OwnerRound::Ended(delivery) => return delivery,
                OwnerRound::PartAdmitted { rows, part } => {
                    send.part_ended();
                    let after = match rest {
                        Some(pending) => pending.cut_after(rows).into_rest(),
                        None => batch.after(rows),
                    };
                    rest = Some(after);
                    out.get_or_insert_default().add(part);
                }
            }
        }
    }

    async fn deliver_owner_round(
        &self,
        context: OwnerDeliveryContext<'_>,
        batch: &RelayRecordBatch,
        initial_way: Option<&StdArc<OwnerRoute>>,
        earlier: Option<&mut PartsOut>,
    ) -> OwnerRound {
        let in_parts = earlier.is_some();
        if context.can_defer
            && !in_parts
            && self.try_defer_for_planned_move(
                context.runtime,
                context.domain,
                context.relay,
                context.part.unit().unit(),
                batch,
            )
        {
            context.announce_departure();
            return OwnerRound::Ended(OwnerDelivery::Admitted);
        }
        if let Some(parts) = earlier {
            let bound = self.remote_ack_timing.load().remote_relay_total_timeout;
            match context
                .while_producer_lives(parts.until_next_may_go(bound))
                .await
            {
                Some(Ok(())) => {}
                Some(Err(unanswered)) => {
                    return OwnerRound::Ended(context.fail_waiting(batch, unanswered));
                }
                None => {
                    return OwnerRound::Ended(reject_owner_delivery(
                        batch,
                        RelayRefusal::ProducerLifetimeEnded,
                    ));
                }
            }
        }
        let Some(dispatcher) = &self.remote_dispatcher else {
            return OwnerRound::Ended(reject_owner_delivery(
                batch,
                RelayRefusal::OwnerDispatcherUnavailable,
            ));
        };
        let unit = context.part.unit();
        let way = match initial_way {
            Some(way) => way.clone(),
            None => unit.owner_route(),
        };
        if way.is_local(self.local_node()) {
            return OwnerRound::Ended(OwnerDelivery::Rerouted(Box::new(batch.clone())));
        }
        let slot = context.part.ingress(&way);
        let channel = RelayDeliveryChannel::new(&slot, context.producer, context.executor);
        let Some(turn) = context.take_turn(batch, channel).await else {
            return OwnerRound::Ended(self.end_unsent_owner_delivery(
                context,
                way.owner(),
                batch,
                channel,
            ));
        };
        // The unit's route may have changed while the batch waited. One that a later revision put in
        // the place of this one, and that leads to the same owner, goes on where this one was.
        let route = unit.owner_route();
        if !route.is_same_way(&way) {
            return OwnerRound::Ended(self.end_unsent_owner_delivery(
                context,
                way.owner(),
                batch,
                channel,
            ));
        }
        // A graph change that closed the gates installs the unit's owner before it opens them, so a
        // unit without one now has none.
        let Some(owner_node) = route.owner() else {
            return OwnerRound::Ended(reject_owner_delivery(batch, RelayRefusal::OwnerUnavailable));
        };
        if owner_node == dispatcher.local_node_id() {
            return OwnerRound::Ended(OwnerDelivery::Rerouted(Box::new(batch.clone())));
        }
        if self
            .deferred_owner_deliveries
            .matches_active_handoff(unit.unit(), owner_node)
        {
            if context.can_defer
                && self.try_defer_for_lost_owner(
                    context.runtime,
                    context.domain,
                    context.relay,
                    unit.unit(),
                    owner_node,
                    batch,
                )
            {
                context.announce_departure();
                return OwnerRound::Ended(OwnerDelivery::Admitted);
            }
            return OwnerRound::Ended(OwnerDelivery::Rerouted(Box::new(batch.clone())));
        }
        if context.can_defer
            && !in_parts
            && self.try_defer_for_planned_move(
                context.runtime,
                context.domain,
                context.relay,
                unit.unit(),
                batch,
            )
        {
            context.announce_departure();
            return OwnerRound::Ended(OwnerDelivery::Admitted);
        }
        // The owner can still be installing the change this route came from. The revision tells it to
        // hold the rows until it has.
        let followed = route.installed_by();
        // What is left is the batch's way to its owner, on which each of the relay's branches has one
        // batch at a time.
        context.announce_departure();
        let now = Instant::now();
        if !turn.waited {
            context
                .runtime
                .count_free_relay_send(context.domain, context.relay, unit, now);
        }
        let timing = dispatcher.registry.timing();
        let deadline = RemoteDispatcher::delivery_deadline_from(now, timing);
        let whole = !in_parts
            && dispatcher
                .delivers_whole(
                    owner_node,
                    &OutboundRelayBody::new(&batch.batch),
                    &batch.acks,
                    &context.payload_of(batch, followed, timing),
                )
                .await;
        let rows = if whole {
            batch.acks.len()
        } else {
            dispatcher.rows_in_a_part([owner_node])
        };
        let course = DeliveryCourse {
            node: owner_node,
            channel,
            deadline,
            timing,
            parts_memory: (!whole).then(|| dispatcher.interconnect.relay_parts_memory()),
        };
        let part_slice = if rows < batch.acks.len() {
            debug!(
                domain = context.domain.as_str(),
                relay = context.relay.as_str(),
                scope = %BranchScope::from(&batch.key),
                target_node = %owner_node,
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
        let sent = part_slice.as_ref().unwrap_or(batch);
        let payload_of = context.payload_of(sent, followed, timing);
        let rows_after = |admitted: usize| (admitted > 0).then(|| batch.after(admitted));
        let records = match dispatcher.send_to_owner(course, sent, &payload_of).await {
            OwnerSend::Admitted(records) => records,
            OwnerSend::Cancelled { admitted } => {
                let after = rows_after(admitted);
                let unsent = after.as_ref().unwrap_or(batch);
                return OwnerRound::Ended(self.end_unsent_owner_delivery(
                    context,
                    Some(owner_node),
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
                return OwnerRound::Ended(
                    context.fail_unprepared(unsent, owner_node, failure, refusal),
                );
            }
            OwnerSend::Refused(refused) => {
                return OwnerRound::Ended(
                    dispatcher
                        .settle_refused_send(self, context, batch, followed, course, refused)
                        .await,
                );
            }
        };
        if part_slice.is_none() {
            return OwnerRound::Ended(OwnerDelivery::Admitted);
        }
        context.part.unit().transit().hand_on_part();
        let mut sent_part = SentPart::default();
        for returned in records.returns() {
            sent_part.add(&dispatcher.registry, owner_node, returned);
        }
        OwnerRound::PartAdmitted {
            rows,
            part: sent_part,
        }
    }

    /// Ends a delivery whose channel ended before the delivery sent the rows of `batch` on it.
    fn end_unsent_owner_delivery(
        &self,
        context: OwnerDeliveryContext<'_>,
        owner_node: Option<&ClusterNodeName>,
        batch: &RelayRecordBatch,
        channel: RelayDeliveryChannel<'_>,
    ) -> OwnerDelivery {
        if channel.producer_ended() {
            return reject_owner_delivery(batch, RelayRefusal::ProducerLifetimeEnded);
        }
        if context.can_defer
            && let Some(owner_node) = owner_node
            && self.try_defer_for_lost_owner(
                context.runtime,
                context.domain,
                context.relay,
                context.part.unit().unit(),
                owner_node,
                batch,
            )
        {
            context.announce_departure();
            return OwnerDelivery::Admitted;
        }
        OwnerDelivery::Rerouted(Box::new(batch.clone()))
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

    async fn settle_refused_send(
        &self,
        services: &RelayBoundaryServices,
        context: OwnerDeliveryContext<'_>,
        batch: &RelayRecordBatch,
        followed: Option<u64>,
        course: DeliveryCourse<'_>,
        refused: RefusedOwnerSend,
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
        if admitted == 0
            && error.current_context().leaves_rows_unadmitted()
            && channel.producer_ended()
        {
            records.clear_unadmitted(self);
            return reject_owner_delivery(batch, RelayRefusal::ProducerLifetimeEnded);
        }
        let unadmitted = Box::new(batch.after(admitted));
        let unit = context.part.unit();
        let mut owner_can_take_them = false;
        let mut handoff_to_swap = false;
        if error.current_context().leaves_rows_unadmitted()
            && !channel.slot.cancellation().is_cancelled()
        {
            if RemoteDispatchError::receiver_left(&error) {
                let _waiting = context.begin_to_wait();
                match self
                    .wait_for_departed_owner(
                        owner_node,
                        channel,
                        deadline,
                        &services.deferred_owner_deliveries,
                        unit.unit(),
                    )
                    .await
                {
                    DepartedOwnerWait::ChannelEnded => {}
                    DepartedOwnerWait::HandOffToSwap => handoff_to_swap = true,
                    DepartedOwnerWait::OwnerReturned => owner_can_take_them = true,
                    DepartedOwnerWait::NodeStopping => {
                        error =
                            error.change_context(RemoteDispatchError::ReceiverLeftWhileStopping {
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
            } else if let RemoteDispatchError::OwnedElsewhere { .. } = error.current_context() {
                let _waiting = context.begin_to_wait();
                let later_route = context.runtime.later_owner_route(unit, followed);
                let standstill = self.stand_still(later_route, channel, deadline);
                let outcome = nervix_primitives::select! {
                    biased;
                    end = standstill => Some(end),
                    () = context.runtime.installation_waits_for_work(context.domain) => {
                        error = error.change_context(RemoteDispatchError::NoRouteBeforeWorkEnds {
                            target: owner_node.clone(),
                        });
                        None
                    }
                };
                match outcome {
                    None | Some(StandstillEnd::ChannelEnded) => {}
                    Some(StandstillEnd::ReceiverCanTakeThem) => owner_can_take_them = true,
                    Some(StandstillEnd::NodeStopping) => {
                        error =
                            error.change_context(RemoteDispatchError::ReceiverLeftWhileStopping {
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
        }
        if error.current_context().leaves_rows_unadmitted()
            && (channel.slot.cancellation().is_cancelled()
                || owner_can_take_them
                || handoff_to_swap)
            && !channel.producer_ended()
        {
            debug!(
                domain = context.domain.as_str(),
                relay = context.relay.as_str(),
                scope = %BranchScope::from(&batch.key),
                named_owner = %owner_node,
                owner_can_take_them,
                handoff_to_swap,
                rows = unadmitted.acks.len(),
                "relay batch that no owner admitted goes to its unit's owner on the current route"
            );
            records.release_unadmitted();
            if context.can_defer
                && services.try_defer_for_lost_owner(
                    context.runtime,
                    context.domain,
                    context.relay,
                    unit.unit(),
                    owner_node,
                    &unadmitted,
                )
            {
                return OwnerDelivery::Admitted;
            }
            return OwnerDelivery::Rerouted(unadmitted);
        }
        warn!(
            domain = context.domain.as_str(),
            relay = context.relay.as_str(),
            scope = %BranchScope::from(&batch.key),
            target_node = %owner_node,
            error = %format_args!("{error:#}"),
            "failed to admit relay batch on its owner"
        );
        let reason = format!("{error:#}");
        records.clear_unadmitted(self);
        for ack in &batch.acks[admitted..] {
            ack.no_ack(reason.clone());
        }
        let cause = error.change_context(RelayRefusal::RemoteAdmission);
        OwnerDelivery::Failed(RelayRejection::new(*unadmitted, cause))
    }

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
        let runtime = Runtime::default();
        let services = test_relay_boundary_services();
        let batch = quiesce_test_batch();
        let domain = domain("default");
        let relay = named::<RelayName>("orders");
        let part = services
            .bind_part(&batch.key, None)
            .expect("an unparametrized relay binds its part");
        let way = part.part().unit().owner_route();

        let delivery = size_of_val(&services.deliver_to_owner(
            Sending {
                runtime: &runtime,
                domain: &domain,
                relay: &relay,
                part: part.part(),
                batch: &batch,
                executor: runtime.executor(),
                producer: None,
                departure: None,
            },
            &way,
        ));
        let sent = size_of_val(&services.send(Sending {
            runtime: &runtime,
            domain: &domain,
            relay: &relay,
            part: part.part(),
            batch: &batch,
            executor: runtime.executor(),
            producer: None,
            departure: None,
        }));
        assert!(
            sent < 2 * delivery,
            "a delivery of {delivery} bytes takes {sent} bytes while a sender's records are kept \
             alive"
        );
        let deferred = size_of_val(&services.deliver_deferred_to_owner(
            &runtime,
            &domain,
            &relay,
            Unit::SINGLE,
            &batch,
            runtime.executor(),
        ));
        assert!(
            deferred < 2 * delivery,
            "a delivery of {delivery} bytes takes {deferred} bytes while a deferred delivery \
             keeps its records alive"
        );
    }
}
