//! The relay owner's routes to the runtime consumers of its relays on other nodes.
//!
//! Layer: data plane.
//!
//! - **Owns.** Delivering an owner's batch to each remote consumer destination of its unit, how many
//!   of its rows one hand-on takes to them, and replacing those destinations when a schedule
//!   publishes them.
//! - **Depends on.** The relay's routing channels, the interconnect dispatcher and the remote
//!   acknowledgement registrations.
//! - **Must not know.** Plexus text, transactions, consensus operations, or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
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

use super::{hand_on::RowsToHandOn, *};
use crate::runtime::{
    relay_batch_delivery::{BatchDelivery, UndeliveredRows},
    relay_batch_parts::SentPart,
    relay_delivery_charge::DeliveryCourse,
    relay_slicing::{EncodedRelayBody, OutboundRelayBody},
};

/// The position the messages of a delivery are counted at before their batch's hand-on begins. A
/// position is integers of a fixed width, so a question names any other in as many bytes; this one
/// never leaves the count.
const COUNTED_MESSAGE: RelayMessagePosition = RelayMessagePosition::new([0; 16], 0);

impl RelayBoundaryServices {
    /// Delivers `batch` to each runtime consumer of `unit` on another node, encoding the body and
    /// storing the records through `executor`, the relay unit's.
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
    /// Takes `batch`'s delivery channels and delivers it to its remote consumers, as an owner's
    /// hand-on and the delivery it leaves to its caller do together.
    #[cfg(test)]
    pub(super) async fn dispatch_remote_runtime_consumers(
        &self,
        domain: &DomainName,
        unit: Unit,
        batch: &RelayRecordBatch,
        executor: &Executor,
    ) -> RelayDispatchResult {
        self.dispatch_remote_runtime_consumers_part(domain, unit, batch, executor, None)
            .await
    }

    /// Takes `batch`'s delivery channels and delivers it to its remote consumers, recording sent
    /// part handles when the batch goes in parts.
    pub(super) async fn dispatch_remote_runtime_consumers_part(
        &self,
        domain: &DomainName,
        unit: Unit,
        batch: &RelayRecordBatch,
        executor: &Executor,
        part: Option<&mut SentPart>,
    ) -> RelayDispatchResult {
        let Some(channels) = self.take_remote_delivery_channels(unit, batch).await else {
            return Ok(());
        };
        self.deliver_through_channels(domain, unit, batch, channels, executor, part)
            .await
    }

    /// How many of `next`'s first rows one hand-on takes to the remote consumers of `unit`: all of
    /// them when this node can hold their delivery to each destination that answers for them, and
    /// otherwise as many as go to all those destinations in one part. The rows after them are for a
    /// hand-on of their own. What is left of a batch in parts goes on in parts to its end.
    ///
    /// The caller holds the hand-on permits of `unit`, so the destinations read here are the ones it
    /// delivers to next, unless a drop withdraws one meanwhile.
    pub(super) async fn rows_handed_on_at_once(
        &self,
        domain: &DomainName,
        unit: Unit,
        next: &RowsToHandOn,
    ) -> usize {
        let rows = next.batch().acks.len();
        let Some(dispatcher) = &self.remote_dispatcher else {
            return rows;
        };
        let consumers = self.remote_runtime_consumers.load_full();
        let whole = match next {
            RowsToHandOn::Batch(batch) => {
                Self::delivers_whole_to_each(dispatcher, domain, unit, batch, &consumers).await
            }
            RowsToHandOn::Rest(_) => false,
        };
        if whole {
            return rows;
        }
        let answering = consumers
            .iter()
            .filter(|consumer| consumer.answers_for(unit))
            .map(|consumer| &consumer.node_id);
        rows.min(dispatcher.rows_in_a_part(answering))
    }

    /// Whether this node can hold the delivery of all rows of `batch`, a batch of `unit`, to each of
    /// `consumers` that answers for them. The delivery to one that does not keeps no records.
    async fn delivers_whole_to_each(
        dispatcher: &RemoteDispatcher,
        domain: &DomainName,
        unit: Unit,
        batch: &RelayRecordBatch,
        consumers: &[RemoteRuntimeConsumer],
    ) -> bool {
        let whole = OutboundRelayBody::new(&batch.batch);
        let timing = dispatcher.registry.timing();
        for consumer in consumers {
            nervix_primitives::task::consume_budget().await;
            if !consumer.answers_for(unit) {
                continue;
            }
            let payload_of = |rows: Range<usize>, encoded: EncodedRelayBody, acks, delivery| {
                routed_payload(RoutedDelivery {
                    ack_timing: timing,
                    decoded_bytes: encoded.decoded_bytes,
                    delivery,
                    first_message: COUNTED_MESSAGE,
                    domain,
                    unit,
                    consumer,
                    batch,
                    rows,
                    batch_ipc: encoded.batch_ipc,
                    acks,
                })
            };
            let delivers = dispatcher
                .delivers_whole(&consumer.node_id, &whole, &batch.acks, &payload_of)
                .await;
            if !delivers {
                return false;
            }
        }
        true
    }

    /// Takes the delivery channel of each remote consumer destination of `batch`'s unit, in the
    /// order the destinations are listed, so a later batch of the same branch reaches each of them
    /// after this one. `None` when the batch goes to no remote consumer.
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
    pub(super) async fn take_remote_delivery_channels(
        &self,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> Option<RemoteDeliveryChannels> {
        let consumers = self.remote_runtime_consumers.load_full();
        if consumers.is_empty() {
            return None;
        }
        let (direct_hold, first_message) = match &batch.relay_hold {
            Some(hold) => (None, hold.first()),
            None => {
                let hold = RelayHeldMessages::admit_local(
                    self.fanout.held_messages(),
                    batch.message_count(),
                    batch.held_bytes(),
                )?;
                let first = hold.first();
                (Some(hold), first)
            }
        };
        // A consumer's node reports the batch's records alive to their sources once it has admitted
        // them, and not before, so this node reports them alive while the batch waits for a
        // channel an earlier delivery of its branch still holds, as while its delivery waits.
        let TakenChannels { taken, ended } = self
            .remote_ack_timing
            .keep_alive_while_pending(batch, self.take_channels(&consumers, unit, batch))
            .await;
        Some(RemoteDeliveryChannels {
            consumers,
            _direct_hold: direct_hold,
            first_message,
            taken,
            ended,
        })
    }

    /// Takes the delivery channel of each destination of `consumers` that runs a consumer of
    /// `unit`, in the order they are listed, until one has ended.
    async fn take_channels(
        &self,
        consumers: &[RemoteRuntimeConsumer],
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> TakenChannels {
        let mut taken = Vec::new();
        // Without a dispatcher the delivery refuses or skips the batch without taking a channel.
        if self.remote_dispatcher.is_none() {
            return TakenChannels {
                taken,
                ended: false,
            };
        }
        for (consumer, destination) in consumers.iter().enumerate() {
            let Some(mode) = destination.mode_for(unit) else {
                continue;
            };
            nervix_primitives::task::consume_budget().await;
            let slot = self.outbound_slot(
                &destination.node_id,
                &destination.relay,
                RelayPayloadKind::Routed,
                &batch.key,
                unit,
            );
            let Some(gate) = slot.lock_for_delivery_owned().await else {
                return TakenChannels { taken, ended: true };
            };
            taken.push(TakenDeliveryChannel {
                consumer,
                mode,
                slot,
                _gate: gate,
            });
        }
        TakenChannels {
            taken,
            ended: false,
        }
    }

    /// Delivers `batch` to the remote consumers whose channels `channels` holds, in order,
    /// encoding the body and storing the records through `executor`, the relay unit's. When it is
    /// a part of a batch in parts, `part` gets what each destination was sent and has to answer.
    pub(super) async fn deliver_through_channels(
        &self,
        domain: &DomainName,
        unit: Unit,
        batch: &RelayRecordBatch,
        channels: RemoteDeliveryChannels,
        executor: &Executor,
        part: Option<&mut SentPart>,
    ) -> RelayDispatchResult {
        // A consumer's node reports the batch's records alive to their sources once it has admitted
        // them, and not before, so this node reports them alive while their deliveries wait. The wait
        // takes its work by value, and an `async fn` keeps a future handed to it twice, so it borrows
        // the deliveries where this call keeps them.
        let deliveries = std::pin::pin!(
            self.deliver_to_remote_runtime_consumers(domain, unit, batch, channels, executor, part)
        );
        self.remote_ack_timing
            .keep_alive_while_pending(batch, deliveries)
            .await
    }

    async fn deliver_to_remote_runtime_consumers(
        &self,
        domain: &DomainName,
        unit: Unit,
        batch: &RelayRecordBatch,
        channels: RemoteDeliveryChannels,
        executor: &Executor,
        mut part: Option<&mut SentPart>,
    ) -> RelayDispatchResult {
        let RemoteDeliveryChannels {
            consumers: remote_runtime_consumers,
            _direct_hold,
            first_message,
            taken,
            ended,
        } = channels;
        let Some(dispatcher) = &self.remote_dispatcher else {
            if remote_runtime_consumers
                .iter()
                .any(|consumer| consumer.mode_for(unit) == Some(AckMode::Attached))
            {
                return RelayRejection::refuse(batch, RelayRefusal::RemoteDispatcherUnavailable);
            }
            return Ok(());
        };
        // Every consumer of this relay receives the same columns; only the acknowledgement
        // obligations differ, so the body is encoded once for the whole fanout and each
        // destination carries a handle to that one allocation.
        //
        // The encode happens once the destinations' delivery channels are taken rather than ahead
        // of the hand-on. A destination's channel is what orders the batches published to it, and
        // an encode is long enough that hoisting it out lets a later batch finish serializing
        // first and reach the channel ahead of an earlier one, delivering the relay out of order.
        let mut outbound = OutboundRelayBody::new(&batch.batch);
        let mut taken = taken.into_iter();
        while let Some(channel) = taken.next() {
            nervix_primitives::task::consume_budget().await;
            let TakenDeliveryChannel {
                consumer,
                mode,
                slot: outbound_slot,
                _gate,
            } = channel;
            let consumer = remote_runtime_consumers
                .get(consumer)
                .verified("a taken channel names a destination of the listed consumers");
            let remote_batch = match mode {
                AckMode::Attached => batch.attached(),
                AckMode::Detached => batch.detached(),
            };
            // Each delivery to a destination takes what it holds of this node's relay memory as one
            // charge while it holds none of it: the records of its rows and its question to the
            // destination, and the body unless the batch's earlier destination left one that the
            // rest finds room beside at once. A batch that is too much for one delivery goes to the
            // destination in several.
            let timing = dispatcher.registry.timing();
            let deadline = dispatcher.delivery_deadline(timing);
            let course = DeliveryCourse {
                node: &consumer.node_id,
                channel: RelayDeliveryChannel::new(&outbound_slot, None, executor),
                deadline,
                timing,
                parts_memory: part
                    .is_some()
                    .then(|| dispatcher.interconnect.relay_parts_memory()),
            };
            let payload_of = |rows: Range<usize>, encoded: EncodedRelayBody, acks, delivery| {
                routed_payload(RoutedDelivery {
                    ack_timing: timing,
                    decoded_bytes: encoded.decoded_bytes,
                    delivery,
                    first_message,
                    domain,
                    unit,
                    consumer,
                    batch: &remote_batch,
                    rows,
                    batch_ipc: encoded.batch_ipc,
                    acks,
                })
            };
            let shares = (mode == AckMode::Attached).then(|| remote_batch.acks.to_vec());
            let delivery = dispatcher
                .deliver_batch(course, &mut outbound, shares, &payload_of)
                .await;
            // The rows a destination admitted before its delivery ended wait for its answer as well.
            if let Some(part) = part.as_deref_mut() {
                let records = match &delivery {
                    BatchDelivery::Admitted(records) => records,
                    BatchDelivery::Ended(undelivered) => &undelivered.records,
                };
                for records in records.returns() {
                    part.add(&dispatcher.registry, &consumer.node_id, records);
                }
            }
            let undelivered = match delivery {
                BatchDelivery::Admitted(_) => continue,
                BatchDelivery::Ended(undelivered) => *undelivered,
            };
            match mode {
                AckMode::Attached => {
                    let refused = RefusedConsumerDelivery {
                        batch,
                        delivered: &remote_batch,
                        later_unserved: ended
                            || taken
                                .as_slice()
                                .iter()
                                .any(|later| later.mode == AckMode::Attached),
                    };
                    return refused.settle(dispatcher, undelivered);
                }
                // A detached destination decides none of the batch's acknowledgements, so what ends
                // its delivery ends that delivery only.
                AckMode::Detached => {
                    warn!(
                        domain = domain.as_str(),
                        scope = %BranchScope::from(&batch.key),
                        target_node = %consumer.node_id,
                        error = %undelivered.end.reason(),
                        "detached remote delivery failed"
                    );
                }
            }
        }
        // A destination's channel ended before the hand-on could take it: the batch goes to the
        // destinations before it and is then refused, as it was when the loop met that channel.
        if ended {
            return RelayRejection::refuse(batch, RelayRefusal::ChannelLifetimeEnded);
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule publication replaces the relay's consumer routes"
        )
    )]
    pub(in crate::runtime) fn replace_remote_runtime_consumers(
        &self,
        consumers: Vec<RemoteRuntimeConsumer>,
    ) {
        let current = self.remote_runtime_consumers.load();
        if *current.as_ref() == consumers {
            return;
        }
        self.channels
            .replace_owner_of(&self.changed_consumer_units(&current, &consumers));
        self.remote_runtime_consumers.store(StdArc::new(consumers));
    }

    /// Stops routing new batches to the remote consumers a drop destroyed, by installing
    /// `remaining`, this relay's remote consumers without them. It is installed only when it
    /// withdraws destinations and changes nothing else: every destination it keeps for a unit was
    /// routed that unit before, with the same mode or detached where it was attached. Any other
    /// change waits for the schedule application that installs it behind its dispatch fence.
    ///
    /// No routing generation is replaced, so no channel of a destination that stays is
    /// interrupted, and a fan-out that already holds a withdrawn destination's channel delivers
    /// there, where the share of a consumer the drop destroyed counts as done. A withdrawn
    /// destination's idle channels end with their branch or with the unit's next routing
    /// generation.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a drop withdraws the relay's routes to the consumers it destroyed"
        )
    )]
    pub(in crate::runtime) fn withdraw_dropped_remote_runtime_consumers(
        &self,
        remaining: Vec<RemoteRuntimeConsumer>,
    ) {
        let current = self.remote_runtime_consumers.load_full();
        if *current == remaining {
            return;
        }
        if !self.only_withdraws(&current, &remaining) {
            return;
        }
        self.remote_runtime_consumers.store(StdArc::new(remaining));
    }

    /// Whether `next` routes each unit to a subset of the destinations `current` routes it to,
    /// each with the mode it had there or detached where it was attached.
    fn only_withdraws(
        &self,
        current: &[RemoteRuntimeConsumer],
        next: &[RemoteRuntimeConsumer],
    ) -> bool {
        #[derive(PartialEq, Eq, PartialOrd, Ord)]
        struct Destination<'a> {
            node_id: &'a ClusterNodeName,
            relay: &'a RelayName,
        }
        let mut routed = BTreeMap::new();
        for consumer in current {
            let destination = Destination {
                node_id: &consumer.node_id,
                relay: &consumer.relay,
            };
            routed.insert(destination, consumer);
        }
        let units = self.partitioning.units();
        for consumer in next {
            let destination = Destination {
                node_id: &consumer.node_id,
                relay: &consumer.relay,
            };
            let Some(before) = routed.get(&destination) else {
                return false;
            };
            for unit in &units {
                let Some(after) = consumer.mode_for(*unit) else {
                    continue;
                };
                match (before.mode_for(*unit), after) {
                    (Some(AckMode::Attached), _) | (Some(AckMode::Detached), AckMode::Detached) => {
                    }
                    (Some(AckMode::Detached), AckMode::Attached) | (None, _) => return false,
                }
            }
        }
        true
    }

    pub(super) fn changed_consumer_units(
        &self,
        current: &[RemoteRuntimeConsumer],
        next: &[RemoteRuntimeConsumer],
    ) -> Vec<Unit> {
        self.partitioning
            .units()
            .into_iter()
            .filter(|unit| {
                let before = current.iter().filter_map(|consumer| {
                    consumer
                        .mode_for(*unit)
                        .map(|mode| (&consumer.node_id, &consumer.relay, mode))
                });
                let after = next.iter().filter_map(|consumer| {
                    consumer
                        .mode_for(*unit)
                        .map(|mode| (&consumer.node_id, &consumer.relay, mode))
                });
                !before.eq(after)
            })
            .collect()
    }

    /// Destinations a forced swap removes from changing units that keep their relay owner.
    /// A destination that still receives the unit retains its settlement obligation, including
    /// when its acknowledgement mode changes or another destination on that unit moves.
    pub(super) fn removed_consumer_routes(
        current: &[RemoteRuntimeConsumer],
        next: &[RemoteRuntimeConsumer],
        units: &[Unit],
        moved_owners: &[Unit],
    ) -> Vec<(Unit, RelayOutboundChannel)> {
        let remaining = next
            .iter()
            .map(|consumer| ((&consumer.node_id, &consumer.relay), consumer))
            .collect::<BTreeMap<_, _>>();
        let mut removed = Vec::new();
        for &unit in units {
            if moved_owners.binary_search(&unit).is_ok() {
                continue;
            }
            for consumer in current
                .iter()
                .filter(|consumer| consumer.mode_for(unit).is_some())
            {
                let destination = (&consumer.node_id, &consumer.relay);
                if remaining
                    .get(&destination)
                    .is_some_and(|next| next.mode_for(unit).is_some())
                {
                    continue;
                }
                removed.push((
                    unit,
                    RelayOutboundChannel {
                        node_id: consumer.node_id.clone(),
                        relay: consumer.relay.clone(),
                        kind: RelayPayloadKind::Routed,
                    },
                ));
            }
        }
        removed
    }
}

/// The delivery channels a batch's hand-on took, in the order of the remote consumer destinations
/// of its unit, with what its delivery to them needs.
pub(super) struct RemoteDeliveryChannels {
    consumers: StdArc<Vec<RemoteRuntimeConsumer>>,
    /// The batch's own hold of its messages, when it brought none from the relay.
    _direct_hold: Option<Arc<RelayMessageHold>>,
    first_message: RelayMessagePosition,
    taken: Vec<TakenDeliveryChannel>,
    /// A destination's channel ended before the hand-on could take it.
    ended: bool,
}

/// One destination's delivery channel, held until the batch's delivery there ends.
struct TakenDeliveryChannel {
    /// The destination's position among the consumers the hand-on read.
    consumer: usize,
    mode: AckMode,
    slot: StdArc<RelayOutboundSlot>,
    _gate: nervix_primitives::sync::OwnedMutexGuard<()>,
}

/// A batch's delivery to a destination that answers for its rows, which ended before the
/// destination admitted every one of them.
struct RefusedConsumerDelivery<'a> {
    batch: &'a RelayRecordBatch,
    /// The destination's copy of the batch, which holds the destination's own shares.
    delivered: &'a RelayRecordBatch,
    /// Whether a later destination that answers for the rows as well gets none of them any more.
    later_unserved: bool,
}

impl RefusedConsumerDelivery<'_> {
    /// Refuses the rows some destination did not get, for what ended the delivery that left
    /// `undelivered`, and gives them back with it.
    ///
    /// Those are the rows this destination did not admit. The rows it did admit are its own to
    /// answer for, unless a later destination gets nothing of the batch any more: their sources
    /// must not take an answer of the destinations before it for the answer of all of them.
    fn settle(
        self,
        dispatcher: &RemoteDispatcher,
        undelivered: UndeliveredRows,
    ) -> RelayDispatchResult {
        let Self {
            batch,
            delivered,
            later_unserved,
        } = self;
        let UndeliveredRows {
            records,
            unstored,
            end,
        } = undelivered;
        // The shares no delivery stored are the destination's own as well, which its copy of the
        // batch holds and answers below.
        drop(unstored);
        let reason = end.reason();
        let cause = end.into_refusal();
        let admitted = records.admitted_rows();
        records.clear_unadmitted(dispatcher);
        for ack in &delivered.acks[admitted..] {
            ack.no_ack(reason.clone());
        }
        let refused = if later_unserved {
            for ack in &batch.acks[..admitted] {
                ack.no_ack(reason.clone());
            }
            batch.clone()
        } else {
            batch.after(admitted)
        };
        Err(RelayRejection::new(refused, cause))
    }
}

/// The channels a hand-on took, and whether a destination's channel ended before it could take it.
struct TakenChannels {
    taken: Vec<TakenDeliveryChannel>,
    ended: bool,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    /// The task of every relay owner holds such a delivery for what it hands on, so keeping the
    /// batch's records alive while the delivery waits takes no room for a second copy of it.
    #[nervix_primitives::test]
    async fn a_delivery_to_consumers_on_other_nodes_is_stored_once() {
        let services = test_relay_boundary_services();
        let batch = quiesce_test_batch();
        let domain = domain("default");
        let executor = Executor::default();

        let delivery = size_of_val(&services.deliver_to_remote_runtime_consumers(
            &domain,
            Unit::SINGLE,
            &batch,
            RemoteDeliveryChannels {
                consumers: StdArc::new(Vec::new()),
                _direct_hold: None,
                first_message: RelayMessagePosition::new([1; 16], 0),
                taken: Vec::new(),
                ended: false,
            },
            &executor,
            None,
        ));
        let kept_alive = size_of_val(&services.dispatch_remote_runtime_consumers(
            &domain,
            Unit::SINGLE,
            &batch,
            &executor,
        ));
        assert!(
            kept_alive < 2 * delivery,
            "a delivery of {delivery} bytes takes {kept_alive} bytes while its records are kept \
             alive"
        );
    }
}
