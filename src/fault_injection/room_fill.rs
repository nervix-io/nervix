//! The room in one node's total a scenario takes, for public remote relay delivery scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The nodes armed to take the free room of their total, the point in its relay work at
//!   which each takes it, the executors the nodes register to be filled at once, and the memory each
//!   fill holds.
//! - **Depends on.** Vocabulary identities and the node's executor.
//! - **Must not know.** Relays, deliveries, acknowledgement watches, record storage or the
//!   interconnect protocol.

use meticulous::OptionExt as _;
use nervix_execution::{DataExtra, DataKind, Executor, Reservation};
use nervix_models::ClusterNodeName;

use super::FaultInjection;

/// The room of one node's total a scenario fills.
#[derive(Debug)]
pub(super) enum RoomFill {
    /// The node takes the free room its relay work at this point needs when its relay work next
    /// reaches it.
    Armed(RoomFillPoint),
    /// The room the fill took, held until the scenario releases it.
    Holding {
        // Held for as long as the fill lasts and never read: the charge is the reservations'
        // existence, not their value.
        _memory: Vec<Reservation>,
    },
}

/// Where in its relay work a node takes the free room an armed fill names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RoomFillPoint {
    /// Just before the node charges the acknowledgement watches of the next delivery another node
    /// sends it.
    AcknowledgementWatches,
    /// Just before the node stores the acknowledgement records of the next delivery it sends
    /// another node.
    RecordStorage,
}

/// The room a fill takes: Data's free room less what it leaves, and the Transfer Extra's free room
/// for a fill that holds back transfer work, which may go past Data into that extra.
#[derive(Debug, Clone, Copy)]
struct FillRoom {
    left_in_data: u64,
    transfer_extra: bool,
}

impl FaultInjection {
    /// Lets the scenario fill the room of `node_id`'s total at once. A node registers the
    /// execution budgets its relay work charges when it joins its cluster.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a node registers its executor once, as it joins its cluster"
        )
    )]
    pub(crate) fn register_room_fill_executor(
        &self,
        node_id: &ClusterNodeName,
        executor: &Executor,
    ) {
        self.inner
            .room_fill_executors
            .insert(node_id.clone(), executor.clone());
    }

    /// Arms `node_id` to take all of the free room its transfers use just before it charges the
    /// acknowledgement watches of the next delivery another node sends it, and to hold that memory
    /// until the scenario releases it.
    pub fn fill_transfer_room_before_next_acknowledgement_watches_on(
        &self,
        node_id: ClusterNodeName,
    ) {
        self.inner.room_fills.insert(
            node_id,
            RoomFill::Armed(RoomFillPoint::AcknowledgementWatches),
        );
    }

    /// Arms `node_id` to take all of the free room its transfers use just before it stores the
    /// acknowledgement records of the next delivery it sends another node, and to hold that
    /// memory until the scenario releases it.
    pub fn fill_transfer_room_before_next_record_storage_on(&self, node_id: ClusterNodeName) {
        self.inner
            .room_fills
            .insert(node_id, RoomFill::Armed(RoomFillPoint::RecordStorage));
    }

    /// Takes all of the free room of `node_id`'s Data now, except one operation's decode scratch
    /// room, and holds it until the scenario releases it.
    ///
    /// The room left lets the node read and answer the relay grant requests it receives, and is
    /// smaller than any grant: a grant reserves a delivery's body, the largest decoded batch and
    /// that same scratch room together, so every grant another node asks this one for is refused
    /// while the fill holds.
    pub fn fill_data_leaving_room_for_no_grant_on(&self, node_id: &ClusterNodeName) {
        let executor = self
            .inner
            .room_fill_executors
            .get(node_id)
            .verified("a node registers its executor as it joins the cluster the scenario started")
            .value()
            .clone();
        // A grant reserves within Data, so Data's room alone holds every grant back.
        let memory = take_free_room(
            &executor,
            FillRoom {
                left_in_data: executor.limits().relay_scratch_bytes.as_u64(),
                transfer_extra: false,
            },
        );
        self.inner
            .room_fills
            .insert(node_id.clone(), RoomFill::Holding { _memory: memory });
    }

    /// Takes all of the free room in Data of `node_id` now, and holds it until the scenario releases
    /// it: every source and every batch arriving from another node then waits for room, while the
    /// work the node has accepted goes on within its extras.
    pub fn fill_data_on(&self, node_id: &ClusterNodeName) {
        let executor = self
            .inner
            .room_fill_executors
            .get(node_id)
            .verified("a node registers its executor as it joins the cluster the scenario started")
            .value()
            .clone();
        let mut memory = take_free_room(
            &executor,
            FillRoom {
                left_in_data: 0,
                transfer_extra: false,
            },
        );
        // A fill on a node that already holds one tops it up: it also takes the room work in
        // motion freed since then, and the room taken before stays taken.
        if let Some(mut fill) = self.inner.room_fills.get_mut(node_id)
            && let RoomFill::Holding { _memory: held } = &mut *fill
        {
            held.append(&mut memory);
            return;
        }
        self.inner
            .room_fills
            .insert(node_id.clone(), RoomFill::Holding { _memory: memory });
    }

    /// Returns the room an armed fill took on `node_id`, and disarms a fill that has not
    /// taken any yet.
    pub fn release_room_fill_on(&self, node_id: &ClusterNodeName) {
        self.inner.room_fills.remove(node_id);
    }

    /// Whether the fill armed on `node_id` holds the room it took.
    pub fn room_fill_holds_on(&self, node_id: &ClusterNodeName) -> bool {
        let Some(fill) = self.inner.room_fills.get(node_id) else {
            return false;
        };
        matches!(fill.value(), RoomFill::Holding { .. })
    }

    /// Takes all of `node_id`'s free room, once, when a scenario armed the fill before the
    /// node charges acknowledgement watches.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario fills the room of a node's total only before the first watches \
                      the node charges after the fill was armed",
            key = "one test node's armed room fill",
            bound = "one keyed entry and one charge of the free room; no guard across await"
        )
    )]
    pub(crate) fn fill_transfer_room_before_acknowledgement_watches_if_armed(
        &self,
        node_id: &ClusterNodeName,
        executor: &Executor,
    ) {
        self.fill_transfer_room_at(node_id, executor, RoomFillPoint::AcknowledgementWatches);
    }

    /// Takes all of `node_id`'s free room, once, when a scenario armed the fill before the
    /// node stores the acknowledgement records of a delivery it sends.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario fills the room of a node's total only before the first record \
                      storage the node charges after the fill was armed",
            key = "one test node's armed room fill",
            bound = "one keyed entry and one charge of the free room; no guard across await"
        )
    )]
    pub(crate) fn fill_transfer_room_before_record_storage_if_armed(
        &self,
        node_id: &ClusterNodeName,
        executor: &Executor,
    ) {
        self.fill_transfer_room_at(node_id, executor, RoomFillPoint::RecordStorage);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario fills the room of a node's total only at the first point of \
                      its relay work it armed the fill for",
            key = "one test node's armed room fill",
            bound = "one keyed entry and one charge of the free room; no guard across await"
        )
    )]
    fn fill_transfer_room_at(
        &self,
        node_id: &ClusterNodeName,
        executor: &Executor,
        point: RoomFillPoint,
    ) {
        let Some(mut fill) = self.inner.room_fills.get_mut(node_id) else {
            return;
        };
        let RoomFill::Armed(armed) = fill.value() else {
            return;
        };
        if *armed != point {
            return;
        }
        // Acknowledgement watches and record storage are transfer work, which may use the Transfer
        // Extra once Data is full.
        let memory = take_free_room(
            executor,
            FillRoom {
                left_in_data: 0,
                transfer_extra: true,
            },
        );
        *fill.value_mut() = RoomFill::Holding { _memory: memory };
    }
}

/// Takes the free room `room` names of `executor`'s total.
fn take_free_room(executor: &Executor, room: FillRoom) -> Vec<Reservation> {
    let mut taken = vec![take_free_data(executor, room.left_in_data)];
    if room.transfer_extra {
        taken.push(take_free_transfer_extra(executor));
    }
    taken
}

/// Reserves all of Data's free room except `left` bytes of it.
fn take_free_data(executor: &Executor, left: u64) -> Reservation {
    // The relay work running beside the fill can take memory between the read and the charge, so
    // the fill charges again what is free then.
    loop {
        let memory = executor.data_memory();
        let room = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a total above Data leaves no free room in it",
            memory
                .limits
                .data
                .as_u64()
                .saturating_sub(memory.total_bytes)
        );
        // Less free room than the fill leaves is taken as none: leaving that room is the fill's
        // whole meaning.
        let taken = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a fill takes no room when less is free than the room it leaves",
            room.saturating_sub(left)
        );
        if let Ok(reservation) = executor.try_reserve(DataKind::Source, taken) {
            return reservation;
        }
    }
}

/// Reserves all of the Transfer Extra's free room, once Data is full.
fn take_free_transfer_extra(executor: &Executor) -> Reservation {
    loop {
        let memory = executor.data_memory();
        let room = memory
            .limits
            .transfer_extra
            .as_u64()
            .checked_sub(memory.extra_used(DataExtra::Transfer))
            .assured("an extra's use stays within its room");
        if let Ok(reservation) = executor.try_reserve(DataKind::Transfer, room) {
            return reservation;
        }
    }
}
