//! A relay batch on its way from its owner to the runtime consumers on another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** Destination-specific relay envelopes. Handing a batch another node's owner routed
//!   here to this node's runtime consumers: its wait while a swap here replaces them, and what its
//!   acknowledgements mean when none is left.
//! - **Depends on.** Typed relay delivery, shared encoded batches, runtime consumer handles and the
//!   relay's gates.
//! - **Must not know.** Plexus text, placement policy, connector drivers or persistence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns routed relay envelopes and their delivery to this node's consumers"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "retained relay routing handles are installed at lifecycle boundaries"
    )
)]

use std::ops::Range;

use super::*;

/// One destination's share of a relay fanout.
///
/// The body is a parameter rather than something this builds, because the fanout encodes it once
/// and every destination carries a handle to that one allocation. Only the target relay and the
/// acknowledgement obligations differ between destinations.
pub(in crate::runtime) struct RoutedDelivery<'a> {
    pub(in crate::runtime) ack_timing: nervix_models::RemoteAckTiming,
    pub(in crate::runtime) decoded_bytes: u64,
    pub(in crate::runtime) delivery: RelayDelivery,
    /// The position of the batch's first message, whichever of its rows the delivery carries.
    pub(in crate::runtime) first_message: RelayMessagePosition,
    pub(in crate::runtime) domain: &'a DomainName,
    /// The unit of the relay whose owner routes the batch.
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) consumer: &'a RemoteRuntimeConsumer,
    pub(in crate::runtime) batch: &'a RelayRecordBatch,
    /// The rows of `batch` the delivery carries.
    pub(in crate::runtime) rows: Range<usize>,
    pub(in crate::runtime) batch_ipc: ChargedBytes,
    pub(in crate::runtime) acks: Vec<Option<RemoteAckRegistration>>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "retained relay handles route each admitted record and keep channel ordering and \
                  fences"
    )
)]
pub(in crate::runtime) fn routed_payload(delivery: RoutedDelivery<'_>) -> RelayPayload {
    let rows = delivery.rows;
    let route = RelayPayloadRoute::Routed(delivery.first_message)
        .at_offset(rows.start.arch_into())
        .assured("a relay numbers every message of a batch before it hands the batch on");
    RelayPayload {
        ack_timing: delivery.ack_timing,
        decoded_bytes: delivery.decoded_bytes,
        delivery: delivery.delivery,
        route,
        domain: delivery.domain.clone(),
        relay: delivery.consumer.relay.clone(),
        unit: delivery.unit,
        branch: payload_branch(delivery.batch),
        key: BranchKey::to_remote_key(&delivery.batch.key),
        batch_ipc: delivery.batch_ipc,
        metadata: delivery
            .batch
            .metadata
            .slice(rows.start, rows.len())
            .to_remote(),
        acks: delivery.acks,
        admission: None,
    }
}

/// The branch of `batch`'s rows, for the node they are sent to.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every relay payload names the branch its rows are counted in"
    )
)]
pub(in crate::runtime) fn payload_branch(batch: &RelayRecordBatch) -> Option<RelayPayloadBranch> {
    Some(RelayPayloadBranch {
        incarnation: batch.acks.branch()?.incarnation(),
        origin: match batch.acks.origin() {
            WorkOrigin::Accepted => RelayRowsOrigin::Accepted,
            WorkOrigin::Generated => RelayRowsOrigin::Generated,
        },
    })
}

impl From<RelayRowsOrigin> for WorkOrigin {
    fn from(origin: RelayRowsOrigin) -> Self {
        match origin {
            RelayRowsOrigin::Accepted => Self::Accepted,
            RelayRowsOrigin::Generated => Self::Generated,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct RemoteRuntimeConsumer {
    pub(in crate::runtime) node_id: ClusterNodeName,
    pub(in crate::runtime) relay: RelayName,
    pub(in crate::runtime) mode: Option<AckMode>,
    pub(in crate::runtime) unit_modes: BTreeMap<Unit, AckMode>,
}

impl RemoteRuntimeConsumer {
    pub(in crate::runtime) fn mode_for(&self, unit: Unit) -> Option<AckMode> {
        match (self.mode, self.unit_modes.get(&unit).copied()) {
            (Some(AckMode::Attached), _) | (_, Some(AckMode::Attached)) => Some(AckMode::Attached),
            (Some(AckMode::Detached), _) | (_, Some(AckMode::Detached)) => Some(AckMode::Detached),
            (None, None) => None,
        }
    }

    /// Whether the consumers there answer for the rows of `unit` that reach them.
    pub(super) fn answers_for(&self, unit: Unit) -> bool {
        self.mode_for(unit) == Some(AckMode::Attached)
    }
}

/// The relay units of one owned relay that have at least one active, non-dropped consumer
/// (processor, emitter or reingestor) assigned to no cluster node in the current schedule.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::runtime) struct UnplacedRuntimeConsumers {
    /// Whether at least one whole-relay consumer (covering every unit) has no assigned node.
    pub(in crate::runtime) whole_relay: bool,
    /// Specific partition units that have an unplaced consumer.
    pub(in crate::runtime) units: BTreeSet<Unit>,
}

impl UnplacedRuntimeConsumers {
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        !self.whole_relay && self.units.is_empty()
    }

    pub(in crate::runtime) fn covers(&self, unit: Unit) -> bool {
        self.whole_relay || self.units.contains(&unit)
    }

    pub(in crate::runtime) fn record(&mut self, unit: Option<Unit>) {
        match unit {
            None => self.whole_relay = true,
            Some(unit) => {
                self.units.insert(unit);
            }
        }
    }

    /// Whether every unit `self` marks unplaced is also marked unplaced by `current`.
    pub(in crate::runtime) fn is_subset_of(&self, current: &Self) -> bool {
        if current.whole_relay {
            return true;
        }
        !self.whole_relay && self.units.is_subset(&current.units)
    }
}

/// Pre-acquired fan-out turns taken before transport admission is acknowledged for one routed
/// batch, keeping earlier-confirmed batches ahead of later ones across relay moves.
#[derive(Debug)]
pub(in crate::runtime) struct RoutedDeliveryTurns {
    pub(super) subscriptions: RelayTurn<RelayRecordBatch>,
    pub(super) attached: RelayTurn<RelayRecordBatch>,
    pub(super) detached: RelayTurn<RelayRecordBatch>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "retained relay handles route each admitted record and keep channel ordering and \
                  fences"
    )
)]
impl RelayBoundaryServices {
    pub(in crate::runtime) fn begin_subscription_turn(&self) -> RelayTurn<RelayRecordBatch> {
        self.fanout.consumers().subscriptions.take_turn()
    }

    pub(in crate::runtime) async fn fanout_local_subscriptions_with_turn(
        &self,
        batch: &RelayRecordBatch,
        turn: RelayTurn<RelayRecordBatch>,
    ) {
        self.fanout
            .consumers()
            .fanout_subscriptions_with_turn(batch, turn)
            .await;
    }

    pub(in crate::runtime) fn begin_routed_turns(&self, unit: Unit) -> RoutedDeliveryTurns {
        let consumers = self.fanout.consumers();
        let subscriptions = consumers.subscriptions.take_turn();
        let (attached, detached) = match self.unit_runtime_consumers.get(&unit) {
            Some(of_unit) => (
                of_unit.audiences.attached.take_turn(),
                of_unit.audiences.detached.take_turn(),
            ),
            None => (
                consumers.attached_runtime_consumers.take_turn(),
                consumers.detached_runtime_consumers.take_turn(),
            ),
        };
        RoutedDeliveryTurns {
            subscriptions,
            attached,
            detached,
        }
    }

    /// Hands a batch another node's owner of `unit` routed here to the runtime consumers this node
    /// runs for it, honouring any turns taken before transport admission was acknowledged.
    ///
    /// While a swap here replaces one of them, the batch waits, and goes to whoever reads the relay
    /// once the swap has ended: the replacement, or the former consumer where the swap failed. A
    /// batch that carries record acknowledgements fails them when no attached consumer of the relay
    /// runs here any more, so its source delivers it again along the owner's current routes rather
    /// than committing a record no consumer processed.
    pub(in crate::runtime) async fn dispatch_routed_message_with_turns(
        &self,
        unit: Unit,
        batch: &mut RelayRecordBatch,
        turns: Option<RoutedDeliveryTurns>,
    ) -> RelayDispatchResult {
        // A batch routed for a relay a drop removed here counts as done, as everything the
        // relay's dropped consumers held does.
        if self.is_dropped() {
            batch.ack_success();
            return Ok(());
        }
        // A delivery into a single partition is refused while a swap here holds that partition's
        // hand-on back. Waiting here can hold back the owner that sent it, and this gate closes
        // before this node's own owners have handed on what they hold, so two nodes that swap at
        // once could wait for each other. The relay's routed gate below closes after that.
        let _unit_permit = if let Some(gate) = self.unit_dispatch_gate(unit) {
            let Some(permit) = gate.try_acquire_hand_on() else {
                return RelayRejection::refuse(
                    batch,
                    RelayRefusal::PartitionRoutingChangedBeforeRoutedDelivery,
                );
            };
            Some(permit)
        } else {
            None
        };
        self.hand_routed_to_this_node(unit, batch, turns).await
    }

    /// Hands a routed `batch` to this node's runtime consumers for `unit`, waiting on the routed
    /// gate while a swap replaces them.
    pub(super) async fn dispatch_routed_runtime_consumers(
        &self,
        unit: Unit,
        batch: &RelayRecordBatch,
        attached_turn: Option<RelayTurn<RelayRecordBatch>>,
        detached_turn: Option<RelayTurn<RelayRecordBatch>>,
    ) -> RelayDispatchResult {
        match self.unit_runtime_consumers.get(&unit) {
            Some(of_unit) => {
                let audiences = &of_unit.audiences;
                let attached = || audiences.attached.publication();
                let detached = || audiences.detached.publication();
                self.hand_on_routed(
                    Some(of_unit),
                    attached,
                    detached,
                    batch,
                    attached_turn,
                    detached_turn,
                )
                .await
            }
            None => {
                let consumers = self.fanout.consumers();
                let attached = || consumers.attached_runtime_consumers.publication();
                let detached = || consumers.detached_runtime_consumers.publication();
                self.hand_on_routed(
                    None,
                    attached,
                    detached,
                    batch,
                    attached_turn,
                    detached_turn,
                )
                .await
            }
        }
    }

    /// Hands a routed `batch` to the consumers `attached` and then to those `detached` selects,
    /// each group in one step, under a permit of the relay's routed gate.
    ///
    /// The delivery gives its wait for room up as soon as the gate closes, so a swap never waits
    /// for a consumer that takes nothing. Once the gate is open again it selects anew, and attached
    /// consumers that have the batch already do not get it twice. Where there was none, the swap
    /// can have attached one that was detached before.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the two local publication callbacks borrow their retained \
                                   common or unit fan-out and only read its immutable \
                                   registration snapshot")
    )]
    async fn hand_on_routed<'a, Selection: RelayConsumerSelection<RelayRecordBatch>>(
        &self,
        of_unit: Option<&UnitRuntimeConsumers>,
        attached: impl Fn() -> RelayPublication<'a, RelayRecordBatch, Selection>,
        detached: impl Fn() -> RelayPublication<'a, RelayRecordBatch, Selection>,
        batch: &RelayRecordBatch,
        mut attached_turn: Option<RelayTurn<RelayRecordBatch>>,
        mut detached_turn: Option<RelayTurn<RelayRecordBatch>>,
    ) -> RelayDispatchResult {
        let gate = self.fanout.routed_gate();
        let mut attached_have_it = false;
        let mut held_back = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            held_back |= gate.is_closed();
            let _permit = gate.acquire_dispatch().await;
            // The relay can have been dropped while the batch waited.
            if self.is_dropped() {
                return Ok(());
            }
            if !attached_have_it {
                let handed = nervix_primitives::select! {
                    biased;
                    handed = self.hand_to_attached(of_unit, &attached, batch, attached_turn.as_ref()) => handed,
                    () = gate.wait_closed() => continue,
                };
                drop(attached_turn.take());
                let readers = handed?;
                if readers == 0 && self.misses_attached_consumer(batch) {
                    return RelayRejection::refuse(batch, RelayRefusal::NoAttachedConsumerOnNode);
                }
                attached_have_it = readers > 0;
            }
            let readers = nervix_primitives::select! {
                biased;
                readers = self.hand_to_detached(of_unit, &detached, batch, detached_turn.as_ref()) => readers,
                () = gate.wait_closed() => continue,
            };
            drop(detached_turn.take());
            if held_back && !attached_have_it && readers == 0 {
                warn!(
                    rows = batch.message_count(),
                    "a change on this node left no reader for a relay batch that waited for it"
                );
            }
            return Ok(());
        }
    }

    /// Whether a routed `batch` that found no attached consumer here must be refused.
    ///
    /// Its owner routed it for a consumer that has since left the node, as when a forced recovery
    /// moves it off a node the scheduler judged unavailable while the batch was in flight. Nothing
    /// here can complete the work its acknowledgements stand for, so completing them would report
    /// records no consumer processed. Where a drop destroyed the consumers before that owner
    /// applied it, their share counts as done instead, as the share of every message they held
    /// does.
    fn misses_attached_consumer(&self, batch: &RelayRecordBatch) -> bool {
        batch.carries_record_acknowledgements()
            && !self.attached_consumers_dropped.load(Ordering::Acquire)
    }
}

#[cfg(test)]
#[path = "relay_boundary_routed_tests.rs"]
mod tests;
