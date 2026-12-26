//! The independent connection pools that isolate internal traffic classes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The traffic classes a node separates its peer connections into, and the execution
//!   memory class and byte limits each one operates under.
//! - **Depends on.** The execution budget the limits are read from.
//! - **Must not know.** Connection lifetime, request dispatch, or what any message means.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use meticulous::OptionExt as _;
use nervix_execution::{Charge, DataKind, Executor, MemoryClass};
use rkyv::{Archive, Deserialize, Serialize};
use strum::{AsRefStr, EnumCount};

use crate::RKYV_RECORD_OVERHEAD_BYTES;

/// The independent connection pools that isolate internal traffic classes.
#[derive(
    Debug,
    Clone,
    Copy,
    Archive,
    Serialize,
    Deserialize,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    AsRefStr,
    EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum PoolClass {
    Management,
    Commands,
    Replication,
    Relay,
    Bulk,
}

impl PoolClass {
    pub const ALL: [Self; 5] = [
        Self::Management,
        Self::Commands,
        Self::Replication,
        Self::Relay,
        Self::Bulk,
    ];

    /// This class's position in the fixed observation arrays it indexes.
    pub const fn index(self) -> usize {
        match self {
            Self::Management => 0,
            Self::Commands => 1,
            Self::Replication => 2,
            Self::Relay => 3,
            Self::Bulk => 4,
        }
    }

    pub(crate) const PRECONNECTED: [Self; 4] = [
        Self::Management,
        Self::Commands,
        Self::Replication,
        Self::Relay,
    ];

    /// Whether this pool's client connections grant each stream the bulk receive window, backed
    /// by a `bulk_window` reservation for as long as the stream is open. Only bulk streams carry
    /// responses large enough to be paced by the other pools' small windows: resource archives,
    /// runtime checkpoints and snapshots.
    pub(crate) const fn grants_bulk_receive_window(self) -> bool {
        matches!(self, Self::Bulk)
    }

    /// The connections one peer keeps open in one direction: what a test of the pool layout
    /// expects a peer to bind before it is transport-ready.
    #[cfg(test)]
    pub(crate) fn preconnected_connections_per_peer() -> usize {
        let mut connections = 0usize;
        for class in Self::PRECONNECTED {
            connections = connections
                .checked_add(class.connections_per_peer())
                .assured("the fixed set of preconnected pool slots fits in usize");
        }
        connections
    }

    pub const fn connections_per_peer(self) -> usize {
        match self {
            Self::Relay => 2,
            Self::Management | Self::Commands | Self::Replication | Self::Bulk => 1,
        }
    }

    pub const fn stream_slots_per_connection(self) -> usize {
        match self {
            Self::Management | Self::Relay => 64,
            // 32 shared command slots, as many again for each kind of request a partition's owner
            // or a unit sends while shared ones wait for it, and one for a branch-table page.
            Self::Commands => 129,
            // One ordered append stream per follower, and room beside it for the ownership
            // handoff requests that share this pool.
            Self::Replication => 8,
            Self::Bulk => 4,
        }
    }

    /// The most streams a connection of any class carries. A server announces its stream limit
    /// before the binding tells it which class the connection has, so it announces this one.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the largest stream count of the interconnect chapter's pool layout"
        )
    )]
    pub(crate) const MOST_STREAM_SLOTS_PER_CONNECTION: usize = {
        let mut most = 0;
        let mut position = 0;
        while position < Self::COUNT {
            let slots = Self::ALL[position].stream_slots_per_connection();
            if slots > most {
                most = slots;
            }
            position += 1;
        }
        most
    };

    /// What a frame of this pool is charged to. Relay frames, the grants and acknowledgements of
    /// transfers between nodes included, are transfer bytes in the node's total: they may use the
    /// Transfer Extra, so an acknowledgement that frees a sender's memory moves on a full node.
    pub(crate) const fn charge(self) -> Charge {
        match self {
            Self::Management => Charge::Class(MemoryClass::Management),
            Self::Commands | Self::Replication => Charge::Class(MemoryClass::Commands),
            Self::Relay => Charge::Data(DataKind::Transfer),
            Self::Bulk => Charge::Class(MemoryClass::Bulk),
        }
    }

    /// The admitted application payload bound for this class. Stream framing can use this
    /// for its independently bounded descriptor before carrying a larger chunked body.
    pub fn payload_limit(self, executor: &Executor) -> u64 {
        match self {
            Self::Management => executor.limits().management_event_bytes.as_u64(),
            Self::Commands => executor.limits().command_bytes.as_u64(),
            Self::Replication => executor.limits().replication_batch_bytes.as_u64(),
            Self::Relay => executor.limits().relay_encoded_bytes.as_u64(),
            Self::Bulk => executor
                .limits()
                .bulk_chunk_bytes
                .as_u64()
                .checked_add(RKYV_RECORD_OVERHEAD_BYTES)
                .assured("the bulk application limit leaves room inside a u64 for rkyv metadata"),
        }
    }

    pub(crate) fn control_body_limit(self, executor: &Executor) -> u64 {
        if self == Self::Bulk {
            return executor
                .limits()
                .bulk_chunk_bytes
                .as_u64()
                .checked_add(2 * RKYV_RECORD_OVERHEAD_BYTES)
                .assured(
                    "the bulk application limit leaves room inside a u64 for nested rkyv metadata",
                );
        }
        self.payload_limit(executor)
    }
}

// Per-class tables are built in `PoolClass::ALL` order and read back through `PoolClass::index`, so
// the two orders must agree.
const _: () = {
    let mut position = 0;
    while position < PoolClass::COUNT {
        assert!(
            PoolClass::ALL[position].index() == position,
            "PoolClass::ALL must list every class at its index",
        );
        position += 1;
    }
};
