//! How one connection's HTTP/2 stream capacity is partitioned between its isolation lanes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** HTTP/2 builder settings and the stream-slot partition each traffic class runs under,
//!   the contract-fixed per-lane streams (`1` active stream plus `1` replacement while the previous
//!   closes) for management, commands, replication and bulk RPC lanes, the memory-derived transfer
//!   streams for bulk byte and inspection streams, the leases taken from them, and the drain that
//!   takes every slot back when a connection retires.
//! - **Depends on.** The traffic classes, the request subquotas they isolate, and the node's
//!   derived bulk transfer capacity.
//! - **Must not know.** Connection lifetime, request dispatch, or what any message means.
//!
//! No non-relay stream count here is chosen by hand: every lane on `Management`, `Commands`,
//! `Replication` and the two `Bulk` RPC lanes gets [`STREAMS_PER_LANE`] (`1` active + `1`
//! replacement). `Bulk::Transfer` slots follow how many receive windows fit the node's transfer memory.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_primitives::sync::atomic::{AtomicBool, Ordering};

use super::*;

/// Streams reserved for one long-lived semantic lane on a connection: one active stream per peer,
/// plus one replacement while the previous generation closes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "contract-fixed per-lane stream count: one active stream per peer and one \
                  replacement while the previous closes"
    )
)]
pub(crate) const STREAMS_PER_LANE: usize = 2;

/// Relay pool streams per connection. Owned by Node Memory 16 and left unchanged here.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the relay pool's stream count is unchanged here and owned by Node Memory 16 \
                  https://app.clickup.com/t/86bd8220c"
    )
)]
pub(crate) const RELAY_STREAMS_PER_CONNECTION: usize = 64;

/// Isolation lanes on one `Management` connection.
const MANAGEMENT_LANES: [RequestSubquota; 9] = [
    RequestSubquota::Shared,
    RequestSubquota::Consensus,
    RequestSubquota::Discovery,
    RequestSubquota::Liveness,
    RequestSubquota::Progress,
    RequestSubquota::Drain,
    RequestSubquota::Admission,
    RequestSubquota::Cancellation,
    RequestSubquota::Acknowledgements,
];

/// Isolation lanes on one `Commands` connection.
///
/// The branch-ownership isolation hierarchy gives each tier its own independent lane so no command
/// waits behind a stream or flow-control window held by a higher tier:
///
/// 1. `Shared`: placements, activity reports, describes, lookups, and one-way `Terminate`.
/// 2. `StateClaim`: processor and materialized-relay claims.
/// 3. `StateForget`: processor key forgets, isolated from claims.
/// 4. `BranchClaim`: cross-partition claims between parametrizer owners.
/// 5. `BranchPublication`: partition-owner publications to followers.
/// 6. `BranchTable`: branch-table pages fetched to install a table.
/// 7. `StagingRoom`: backup staging-room reservations on a peer, which may wait for any operation
///    above and which no command waits for.
const COMMANDS_LANES: [RequestSubquota; 7] = [
    RequestSubquota::Shared,
    RequestSubquota::StateClaim,
    RequestSubquota::StateForget,
    RequestSubquota::BranchClaim,
    RequestSubquota::BranchPublication,
    RequestSubquota::BranchTable,
    RequestSubquota::StagingRoom,
];

/// Isolation lanes on one `Replication` connection.
const REPLICATION_LANES: [RequestSubquota; 2] = [RequestSubquota::Shared, RequestSubquota::Append];

/// Joint RPC lanes on one `Bulk` connection, beside its memory-derived `Transfer` streams.
const BULK_JOINT_LANES: [RequestSubquota; 2] = [RequestSubquota::Shared, RequestSubquota::Snapshot];

pub(crate) const fn management_streams() -> usize {
    MANAGEMENT_LANES.len() * STREAMS_PER_LANE
}

pub(crate) const fn commands_streams() -> usize {
    COMMANDS_LANES.len() * STREAMS_PER_LANE
}

pub(crate) const fn replication_streams() -> usize {
    REPLICATION_LANES.len() * STREAMS_PER_LANE
}

pub(crate) const fn bulk_joint_streams() -> usize {
    BULK_JOINT_LANES.len() * STREAMS_PER_LANE
}

/// Stream slots one connection of `class` carries, given the node's memory-derived
/// `bulk_transfer_streams`.
pub(crate) fn stream_slots_for_class(class: PoolClass, bulk_transfer_streams: usize) -> usize {
    match class {
        PoolClass::Management => management_streams(),
        PoolClass::Commands => commands_streams(),
        PoolClass::Replication => replication_streams(),
        PoolClass::Relay => RELAY_STREAMS_PER_CONNECTION,
        PoolClass::Bulk => bulk_joint_streams()
            .checked_add(bulk_transfer_streams.max(1))
            .assured("bulk stream slots fit usize"),
    }
}

/// One connection's stream-slot partition, and the fence that ends leasing from it once the
/// connection drains.
///
/// Tokio's owned permits retain a `std::sync::Arc` to their one semaphore after the connection
/// quota bundle is no longer borrowed. The surrounding `triomphe::Arc` keeps cloning a complete
/// quota bundle to one reference-count operation.
#[derive(Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "retained stream quotas are charged for each admitted stream"
    )
)]
pub(super) struct StreamSlotQuotas {
    inner: Arc<StreamSlotQuotasInner>,
}

struct StreamSlotQuotasInner {
    /// Raised when the connection begins to drain and never lowered, because a drained connection
    /// is closed rather than reused.
    ///
    /// The semaphores decide what the drain waits for: it takes every permit back, so a lease
    /// whose slot came first is one the drain waits for, and a lease after the drain holds every
    /// permit finds none left. A lease also reads this after taking its slot and returns the slot
    /// when it is raised, which stops leasing as soon as the drain begins rather than once the
    /// drain holds every permit.
    draining: AtomicBool,
    partition: StreamSlotPartition,
    capacity: usize,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a retained stream partition admits and drains stream slots for recurring streams"
    )
)]
enum StreamSlotPartition {
    Management(ManagementStreamSlotQuotas),
    Commands(CommandsStreamSlotQuotas),
    Replication(ReplicationStreamSlotQuotas),
    Bulk(BulkStreamSlotQuotas),
    Shared {
        capacity: usize,
        slots: StdArc<Semaphore>,
    },
}

struct ManagementStreamSlotQuotas {
    shared: StdArc<Semaphore>,
    consensus: StdArc<Semaphore>,
    discovery: StdArc<Semaphore>,
    liveness: StdArc<Semaphore>,
    progress: StdArc<Semaphore>,
    drain: StdArc<Semaphore>,
    admission: StdArc<Semaphore>,
    cancellation: StdArc<Semaphore>,
    acknowledgements: StdArc<Semaphore>,
}

struct CommandsStreamSlotQuotas {
    shared: StdArc<Semaphore>,
    state_claim: StdArc<Semaphore>,
    state_forget: StdArc<Semaphore>,
    branch_claim: StdArc<Semaphore>,
    branch_publication: StdArc<Semaphore>,
    branch_table: StdArc<Semaphore>,
    staging_room: StdArc<Semaphore>,
}

struct ReplicationStreamSlotQuotas {
    shared: StdArc<Semaphore>,
    append: StdArc<Semaphore>,
}

struct BulkStreamSlotQuotas {
    shared: StdArc<Semaphore>,
    snapshot: StdArc<Semaphore>,
    transfer_capacity: usize,
    transfer: StdArc<Semaphore>,
}

impl StreamSlotQuotas {
    pub(super) fn new(class: PoolClass, bulk_transfer_streams: usize) -> Self {
        let bulk_transfer_streams = bulk_transfer_streams.max(1);
        Self {
            inner: Arc::new(StreamSlotQuotasInner {
                draining: AtomicBool::new(false),
                partition: StreamSlotPartition::new(class, bulk_transfer_streams),
                capacity: stream_slots_for_class(class, bulk_transfer_streams),
            }),
        }
    }

    /// Apply the peer's advertised stream limit after the binding reply and before publication.
    ///
    /// Every contract-fixed lane (`Management`, `Commands`, `Replication`, and the `Shared` and
    /// `Snapshot` joint lanes on `Bulk`) keeps its [`STREAMS_PER_LANE`] streams; only variable
    /// pools (`Bulk::Transfer` and `Relay`) shrink to a smaller peer limit.
    pub(super) fn negotiate(
        &mut self,
        class: PoolClass,
        peer_limit: usize,
    ) -> Result<(), Report<TransportError>> {
        let inner = Arc::get_mut(&mut self.inner)
            .verified("binding owns the unpublished stream partition exclusively");
        match &mut inner.partition {
            StreamSlotPartition::Management(_)
            | StreamSlotPartition::Commands(_)
            | StreamSlotPartition::Replication(_) => {
                let minimum = inner.capacity;
                if peer_limit < minimum {
                    return Err(Report::new(TransportError::Http2StreamCapacity {
                        class,
                        advertised: peer_limit,
                        minimum,
                    }));
                }
                Ok(())
            }
            StreamSlotPartition::Bulk(quotas) => {
                let minimum = bulk_joint_streams() + 1;
                if peer_limit < minimum {
                    return Err(Report::new(TransportError::Http2StreamCapacity {
                        class,
                        advertised: peer_limit,
                        minimum,
                    }));
                }
                let capacity = peer_limit.min(inner.capacity);
                let remaining = capacity
                    .checked_sub(bulk_joint_streams())
                    .verified("negotiated bulk capacity covers every joint lane");
                let removed = quotas
                    .transfer_capacity
                    .checked_sub(remaining)
                    .verified("negotiated bulk transfer capacity never exceeds the local one");
                if removed > 0 {
                    let removed = u32::try_from(removed)
                        .assured("the local bulk stream partition fits HTTP/2's setting width");
                    quotas
                        .transfer
                        .try_acquire_many(removed)
                        .verified("no stream leases exist before the binding is published")
                        .forget();
                }
                quotas.transfer_capacity = remaining;
                inner.capacity = capacity;
                Ok(())
            }
            StreamSlotPartition::Shared { slots, capacity } => {
                let minimum = 1;
                if peer_limit < minimum {
                    return Err(Report::new(TransportError::Http2StreamCapacity {
                        class,
                        advertised: peer_limit,
                        minimum,
                    }));
                }
                let negotiated = peer_limit.min(inner.capacity);
                let removed = (*capacity)
                    .checked_sub(negotiated)
                    .verified("negotiated shared capacity never exceeds the local one");
                if removed > 0 {
                    let removed = u32::try_from(removed)
                        .assured("the local stream partition fits HTTP/2's setting width");
                    slots
                        .try_acquire_many(removed)
                        .verified("no stream leases exist before the binding is published")
                        .forget();
                }
                *capacity = negotiated;
                inner.capacity = negotiated;
                Ok(())
            }
        }
    }

    /// Lease one stream slot from `subquota`, unless every slot it reserves is already leased or
    /// the connection has begun to drain.
    pub(super) fn try_lease(&self, subquota: RequestSubquota) -> Option<OwnedSemaphorePermit> {
        let quota = self
            .inner
            .partition
            .for_subquota(subquota)
            .assured("reserved stream subquotas are assigned to their configured pool");
        let slot = StdArc::clone(quota).try_acquire_owned().ok()?;
        if self.inner.draining.load(Ordering::SeqCst) {
            drop(slot);
            return None;
        }
        Some(slot)
    }

    /// Stream slots currently leased on this connection: its negotiated capacity, less what its
    /// subquotas still hold free.
    pub(super) fn leased(&self) -> usize {
        self.inner
            .capacity
            .checked_sub(self.inner.partition.available())
            .verified("stream permits are only taken and returned by this connection's leases")
    }

    /// Stop leasing from this connection, and return the wait for every slot leased before that.
    ///
    /// Leasing stops when this is called rather than when the wait is first polled, so a caller
    /// that races the wait against a deadline has fenced the connection either way. Once the wait
    /// completes no slot is leased, and none is leased afterwards.
    pub(super) fn drain(&self) -> impl Future<Output = ()> + Send + '_ {
        self.inner.draining.store(true, Ordering::SeqCst);
        self.inner.partition.drain()
    }
}

impl StreamSlotPartition {
    fn new(class: PoolClass, bulk_transfer_streams: usize) -> Self {
        match class {
            PoolClass::Management => Self::Management(ManagementStreamSlotQuotas {
                shared: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                consensus: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                discovery: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                liveness: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                progress: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                drain: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                admission: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                cancellation: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                acknowledgements: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
            }),
            PoolClass::Commands => Self::Commands(CommandsStreamSlotQuotas {
                shared: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                state_claim: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                state_forget: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                branch_claim: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                branch_publication: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                branch_table: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                staging_room: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
            }),
            PoolClass::Replication => Self::Replication(ReplicationStreamSlotQuotas {
                shared: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                append: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
            }),
            PoolClass::Bulk => Self::Bulk(BulkStreamSlotQuotas {
                shared: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                snapshot: StdArc::new(Semaphore::new(STREAMS_PER_LANE)),
                transfer_capacity: bulk_transfer_streams,
                transfer: StdArc::new(Semaphore::new(bulk_transfer_streams)),
            }),
            PoolClass::Relay => Self::Shared {
                capacity: RELAY_STREAMS_PER_CONNECTION,
                slots: StdArc::new(Semaphore::new(RELAY_STREAMS_PER_CONNECTION)),
            },
        }
    }

    fn for_subquota(&self, subquota: RequestSubquota) -> Option<&StdArc<Semaphore>> {
        match self {
            Self::Management(quotas) => quotas.for_subquota(subquota),
            Self::Commands(quotas) => quotas.for_subquota(subquota),
            Self::Replication(quotas) => quotas.for_subquota(subquota),
            Self::Bulk(quotas) => quotas.for_subquota(subquota),
            Self::Shared { slots, .. } => {
                if let RequestSubquota::Shared = subquota {
                    Some(slots)
                } else {
                    None
                }
            }
        }
    }

    /// Free slots across the whole partition.
    fn available(&self) -> usize {
        match self {
            Self::Management(quotas) => quotas.available(),
            Self::Commands(quotas) => quotas.available(),
            Self::Replication(quotas) => quotas.available(),
            Self::Bulk(quotas) => quotas.available(),
            Self::Shared { slots, .. } => slots.available_permits(),
        }
    }

    async fn drain(&self) {
        match self {
            Self::Management(quotas) => quotas.drain().await,
            Self::Commands(quotas) => quotas.drain().await,
            Self::Replication(quotas) => quotas.drain().await,
            Self::Bulk(quotas) => quotas.drain().await,
            Self::Shared { capacity, slots } => {
                let permit = drain_quota(RequestSubquota::Shared, *capacity, slots).await;
                drop(permit);
            }
        }
    }
}

impl CommandsStreamSlotQuotas {
    fn available(&self) -> usize {
        available_permits([
            &self.shared,
            &self.state_claim,
            &self.state_forget,
            &self.branch_claim,
            &self.branch_publication,
            &self.branch_table,
            &self.staging_room,
        ])
    }

    fn for_subquota(&self, subquota: RequestSubquota) -> Option<&StdArc<Semaphore>> {
        match subquota {
            RequestSubquota::Shared => Some(&self.shared),
            RequestSubquota::StateClaim => Some(&self.state_claim),
            RequestSubquota::StateForget => Some(&self.state_forget),
            RequestSubquota::BranchClaim => Some(&self.branch_claim),
            RequestSubquota::BranchPublication => Some(&self.branch_publication),
            RequestSubquota::BranchTable => Some(&self.branch_table),
            RequestSubquota::StagingRoom => Some(&self.staging_room),
            RequestSubquota::Append
            | RequestSubquota::Transfer
            | RequestSubquota::Snapshot
            | RequestSubquota::Consensus
            | RequestSubquota::Discovery
            | RequestSubquota::Liveness
            | RequestSubquota::Progress
            | RequestSubquota::Drain
            | RequestSubquota::Admission
            | RequestSubquota::Cancellation
            | RequestSubquota::Acknowledgements => None,
        }
    }

    async fn drain(&self) {
        let mut drained = Vec::with_capacity(COMMANDS_LANES.len());
        for subquota in COMMANDS_LANES {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the commands drain list names only commands subquotas");
            drained.push(drain_quota(subquota, STREAMS_PER_LANE, quota).await);
        }
    }
}

impl ManagementStreamSlotQuotas {
    fn available(&self) -> usize {
        available_permits([
            &self.shared,
            &self.consensus,
            &self.discovery,
            &self.liveness,
            &self.progress,
            &self.drain,
            &self.admission,
            &self.cancellation,
            &self.acknowledgements,
        ])
    }

    fn for_subquota(&self, subquota: RequestSubquota) -> Option<&StdArc<Semaphore>> {
        match subquota {
            RequestSubquota::Shared => Some(&self.shared),
            RequestSubquota::Consensus => Some(&self.consensus),
            RequestSubquota::Discovery => Some(&self.discovery),
            RequestSubquota::Liveness => Some(&self.liveness),
            RequestSubquota::Progress => Some(&self.progress),
            RequestSubquota::Drain => Some(&self.drain),
            RequestSubquota::Admission => Some(&self.admission),
            RequestSubquota::Cancellation => Some(&self.cancellation),
            RequestSubquota::Acknowledgements => Some(&self.acknowledgements),
            RequestSubquota::Append
            | RequestSubquota::Transfer
            | RequestSubquota::Snapshot
            | RequestSubquota::BranchTable
            | RequestSubquota::BranchPublication
            | RequestSubquota::BranchClaim
            | RequestSubquota::StateClaim
            | RequestSubquota::StateForget
            | RequestSubquota::StagingRoom => None,
        }
    }

    async fn drain(&self) {
        let mut drained = Vec::with_capacity(MANAGEMENT_LANES.len());
        for subquota in MANAGEMENT_LANES {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the management drain list names only management subquotas");
            drained.push(drain_quota(subquota, STREAMS_PER_LANE, quota).await);
        }
    }
}

impl ReplicationStreamSlotQuotas {
    fn available(&self) -> usize {
        available_permits([&self.shared, &self.append])
    }

    fn for_subquota(&self, subquota: RequestSubquota) -> Option<&StdArc<Semaphore>> {
        match subquota {
            RequestSubquota::Shared => Some(&self.shared),
            RequestSubquota::Append => Some(&self.append),
            RequestSubquota::Transfer
            | RequestSubquota::Snapshot
            | RequestSubquota::Consensus
            | RequestSubquota::Discovery
            | RequestSubquota::Liveness
            | RequestSubquota::Progress
            | RequestSubquota::Drain
            | RequestSubquota::Admission
            | RequestSubquota::Cancellation
            | RequestSubquota::Acknowledgements
            | RequestSubquota::BranchTable
            | RequestSubquota::BranchPublication
            | RequestSubquota::BranchClaim
            | RequestSubquota::StateClaim
            | RequestSubquota::StateForget
            | RequestSubquota::StagingRoom => None,
        }
    }

    async fn drain(&self) {
        let mut drained = Vec::with_capacity(REPLICATION_LANES.len());
        for subquota in REPLICATION_LANES {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the replication drain list names only replication subquotas");
            drained.push(drain_quota(subquota, STREAMS_PER_LANE, quota).await);
        }
    }
}

impl BulkStreamSlotQuotas {
    fn available(&self) -> usize {
        available_permits([&self.shared, &self.snapshot, &self.transfer])
    }

    fn for_subquota(&self, subquota: RequestSubquota) -> Option<&StdArc<Semaphore>> {
        match subquota {
            RequestSubquota::Shared => Some(&self.shared),
            RequestSubquota::Snapshot => Some(&self.snapshot),
            RequestSubquota::Transfer => Some(&self.transfer),
            RequestSubquota::Append
            | RequestSubquota::Consensus
            | RequestSubquota::Discovery
            | RequestSubquota::Liveness
            | RequestSubquota::Progress
            | RequestSubquota::Drain
            | RequestSubquota::Admission
            | RequestSubquota::Cancellation
            | RequestSubquota::Acknowledgements
            | RequestSubquota::BranchTable
            | RequestSubquota::BranchPublication
            | RequestSubquota::BranchClaim
            | RequestSubquota::StateClaim
            | RequestSubquota::StateForget
            | RequestSubquota::StagingRoom => None,
        }
    }

    async fn drain(&self) {
        let quotas = [
            (RequestSubquota::Shared, STREAMS_PER_LANE),
            (RequestSubquota::Snapshot, STREAMS_PER_LANE),
            (RequestSubquota::Transfer, self.transfer_capacity),
        ];
        let mut drained = Vec::with_capacity(quotas.len());
        for (subquota, capacity) in quotas {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the bulk drain list names only bulk subquotas");
            drained.push(drain_quota(subquota, capacity, quota).await);
        }
    }
}

/// Reclaim one subquota once its previously leased streams have finished.
async fn drain_quota(
    subquota: RequestSubquota,
    capacity: usize,
    slots: &StdArc<Semaphore>,
) -> OwnedSemaphorePermit {
    let available = slots.available_permits();
    if available < capacity {
        let outstanding = capacity
            .checked_sub(available)
            .verified("the check above found permits still leased");
        debug!(
            ?subquota,
            outstanding, "connection drain waiting for stream leases"
        );
    }
    let permits = u32::try_from(capacity)
        .assured("stream-slot capacity is bounded by the connection's HTTP/2 setting");
    StdArc::clone(slots)
        .acquire_many_owned(permits)
        .await
        .assured("interconnect stream-slot semaphores are never closed")
}

/// Free slots across one connection's whole stream partition.
fn available_permits<const QUOTAS: usize>(quotas: [&StdArc<Semaphore>; QUOTAS]) -> usize {
    let mut available = 0;
    for quota in quotas {
        available = super::increment(available, quota.available_permits());
    }
    available
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks;

#[cfg(all(test, feature = "shuttle"))]
mod branch_ownership_shuttle_checks;

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
))]
mod reset_memory_tests;

/// h2's budget for the framing overhead of the small DATA frames a receiver holds, switched off on
/// both ends of every node-to-node connection.
///
/// HTTP/2 flow control already bounds what a node holds from a peer: the receive windows in
/// bytes, and in frames too, since every frame the budget counts carries at least one byte. A peer
/// that sends past a window ends the connection with `FLOW_CONTROL_ERROR` before the budget counts
/// the frame, so a budget could stop only frames the windows admitted, such as the backlog of a
/// slow reader whose peer is live and healthy, and closing a connection for that breaks the
/// interconnect's liveness rule. h2 takes the budget as a byte count with no way to switch it off,
/// so the largest count it accepts stands for off.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "HTTP/2 flow control alone bounds what a node holds unread from another node, as \
                  the interconnect chapter's Declared Transport Policy states; h2 takes its small \
                  DATA frame budget as a byte count with no off switch, so the largest count it \
                  accepts switches that guard off"
    )
)]
const UNLIMITED_DATA_FRAME_BUDGET: usize = usize::MAX;

/// How many empty DATA frames that do not end their stream, beyond each stream's allowance, a node
/// accepts from another node over a connection's life: none.
///
/// No interconnect writer sends one. Each sends bytes only once flow control grants it credit, and
/// sends an empty DATA frame only to end its stream, which h2 does not count. h2 lets each stream
/// send one such frame uncounted when it opens and again after each nonempty DATA frame, and counts
/// every other one, including any on a stream it discards. A counted frame therefore comes only
/// from a peer that breaks the interconnect's framing, and h2 closes the connection with
/// `ENHANCE_YOUR_CALM` at the first one. The frames carry no bytes, so flow control does not bound
/// how many a peer sends, and this limit is never switched off.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "no interconnect writer sends an empty DATA frame that does not end its stream, \
                  so any that h2 counts beyond each stream's allowance breaks the interconnect's \
                  framing, as the interconnect chapter's Declared Transport Policy states"
    )
)]
const EMPTY_DATA_FRAME_LIMIT: usize = 0;

/// How long a node remembers a stream it reset, so that frames its peer sent before it learned of
/// the reset are dropped rather than answered: five seconds, h2's own default, adopted as Nervix's.
///
/// h2 answers a frame for a stream it no longer remembers with `RST_STREAM(STREAM_CLOSED)` and
/// counts that reset toward the connection's error-reset limit. Nothing about the interconnect calls
/// for another value, so Nervix keeps h2's and declares it here, where an h2 upgrade that moves the
/// default revises it rather than changing it unnoticed.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "h2's own default at the release Nervix pins, DEFAULT_RESET_STREAM_SECS in h2 \
                  0.4.21, which the interconnect chapter's Declared Transport Policy adopts and \
                  an h2 upgrade that moves it revises"
    )
)]
const RESET_STREAM_DURATION: Duration = Duration::from_secs(5);

/// How many reset streams a connection remembers for each stream its peer may open at once: two,
/// h2's own default rule, adopted as Nervix's.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "h2's own default rule at the release Nervix pins, RESET_STREAM_LIMIT_MULTIPLIER \
                  in h2 0.4.21, which the interconnect chapter's Declared Transport Policy adopts \
                  and an h2 upgrade that moves it revises"
    )
)]
const REMEMBERED_RESETS_PER_STREAM: usize = 2;

/// The fewest reset streams a connection remembers, however few streams its peer may open: 50,
/// h2's own default rule, adopted as Nervix's.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "h2's own default rule at the release Nervix pins, MIN_DEFAULT_RESET_STREAM_MAX \
                  in h2 0.4.21, which the interconnect chapter's Declared Transport Policy adopts \
                  and an h2 upgrade that moves it revises"
    )
)]
const MIN_REMEMBERED_RESET_STREAMS: usize = 50;

/// The HPACK header table each end lets its peer's encoder fill: 4,096 bytes, the size every
/// HTTP/2 connection starts with, which both ends now announce rather than leave implicit.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 7541 section 4.2 and RFC 9113 section 6.5.2 start \
                  SETTINGS_HEADER_TABLE_SIZE at 4,096 octets"
    )
)]
const HEADER_TABLE_BYTES: u32 = 4096;

/// The reset streams a connection whose peer may open `streams` streams at once remembers, so that
/// frames the peer sent before it learned of a reset are dropped: twice `streams`, and at least
/// [`MIN_REMEMBERED_RESET_STREAMS`], as h2 counts them by default. Past that number, h2 forgets the
/// stream it reset longest ago.
fn remembered_reset_streams(streams: usize) -> usize {
    streams
        .checked_mul(REMEMBERED_RESETS_PER_STREAM)
        .assured("a connection's stream slots fit the reset-stream memory limit")
        .max(MIN_REMEMBERED_RESET_STREAMS)
}

/// The streams a peer may cancel before this node accepts them, and those this node may reset over
/// its peer's errors, before the connection ends: [`RESET_ROUNDS`] times the connection's stream
/// limit.
fn reset_limit(streams: usize) -> usize {
    streams
        .checked_mul(RESET_ROUNDS)
        .assured("a connection's stream slots fit the HTTP/2 reset-stream cap")
}

pub(super) fn configure_client_builder(
    builder: &mut client::Builder,
    state: &super::TransportState,
    class: PoolClass,
) -> Result<(), Report<TransportError>> {
    let stream_slots = state.stream_slots_for_class(class);
    let streams = u32::try_from(stream_slots).map_err(|_| TransportError::InvalidOptions {
        reason: "pool stream slots exceed the HTTP/2 setting width".to_string(),
    })?;
    let resets = reset_limit(stream_slots);
    let windows = state.receive_windows(class);
    builder
        .initial_window_size(windows.stream)
        .initial_connection_window_size(windows.connection)
        .max_frame_size(
            u32::try_from(BODY_CHUNK_BYTES).assured("the default HTTP/2 frame fits u32"),
        )
        .max_header_list_size(state.options.max_header_bytes)
        .header_table_size(HEADER_TABLE_BYTES)
        .max_concurrent_streams(streams)
        .initial_max_send_streams(stream_slots)
        .max_local_error_reset_streams(Some(resets))
        .max_pending_accept_reset_streams(resets)
        .max_concurrent_reset_streams(remembered_reset_streams(stream_slots))
        .reset_stream_duration(RESET_STREAM_DURATION)
        .max_send_buffer_size(BODY_CHUNK_BYTES)
        .data_frame_budget(UNLIMITED_DATA_FRAME_BUDGET)
        .max_empty_data_frames(EMPTY_DATA_FRAME_LIMIT);
    Ok(())
}

pub(super) fn configure_server_builder(
    builder: &mut server::Builder,
    options: &TransportOptions,
    stream_slots: usize,
) -> Result<(), Report<TransportError>> {
    let streams = u32::try_from(stream_slots).map_err(|_| TransportError::InvalidOptions {
        reason: "pool stream slots exceed the HTTP/2 setting width".to_string(),
    })?;
    let resets = reset_limit(stream_slots);
    builder
        .initial_window_size(options.initial_stream_window_bytes)
        .initial_connection_window_size(options.initial_connection_window_bytes)
        .max_frame_size(
            u32::try_from(BODY_CHUNK_BYTES).assured("the default HTTP/2 frame fits u32"),
        )
        .max_header_list_size(options.max_header_bytes)
        .header_table_size(HEADER_TABLE_BYTES)
        .max_concurrent_streams(streams)
        .max_local_error_reset_streams(Some(resets))
        .max_pending_accept_reset_streams(resets)
        .max_concurrent_reset_streams(remembered_reset_streams(stream_slots))
        .reset_stream_duration(RESET_STREAM_DURATION)
        .max_send_buffer_size(BODY_CHUNK_BYTES)
        .data_frame_budget(UNLIMITED_DATA_FRAME_BUDGET)
        .max_empty_data_frames(EMPTY_DATA_FRAME_LIMIT);
    Ok(())
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
))]
mod negotiation_tests {
    use super::*;

    #[nervix_primitives::test]
    async fn a_negotiated_bulk_partition_retains_joint_lanes_and_drains_its_actual_capacity() {
        let mut quotas = StreamSlotQuotas::new(PoolClass::Bulk, 16);
        quotas
            .negotiate(PoolClass::Bulk, bulk_joint_streams() + 2)
            .assured("the advertised streams hold every joint lane and two transfer streams");
        let first = quotas
            .try_lease(RequestSubquota::Transfer)
            .assured("first transfer slot");
        let second = quotas
            .try_lease(RequestSubquota::Transfer)
            .assured("second transfer slot");
        assert!(quotas.try_lease(RequestSubquota::Transfer).is_none());
        let shared = quotas
            .try_lease(RequestSubquota::Shared)
            .assured("full transfer capacity preserves the shared RPC lane");
        let snapshot = quotas
            .try_lease(RequestSubquota::Snapshot)
            .assured("full transfer capacity preserves the snapshot RPC lane");
        assert_eq!(quotas.leased(), 4);
        let drain = quotas.drain();
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(quotas.try_lease(RequestSubquota::Snapshot).is_none());
        drop((first, second, shared, snapshot));
        assert!(futures_util::poll!(&mut drain).is_ready());
        assert!(quotas.try_lease(RequestSubquota::Transfer).is_none());
    }

    #[test]
    fn a_peer_cannot_consume_any_contract_lane_or_the_last_transfer_slot() {
        for (class, minimum, probe) in [
            (
                PoolClass::Management,
                management_streams(),
                RequestSubquota::Consensus,
            ),
            (
                PoolClass::Commands,
                commands_streams(),
                RequestSubquota::StateForget,
            ),
            (
                PoolClass::Replication,
                replication_streams(),
                RequestSubquota::Append,
            ),
            (
                PoolClass::Bulk,
                bulk_joint_streams() + 1,
                RequestSubquota::Transfer,
            ),
            (PoolClass::Relay, 1, RequestSubquota::Shared),
        ] {
            let mut quotas = StreamSlotQuotas::new(class, 8);
            let refusal = quotas
                .negotiate(class, minimum - 1)
                .err()
                .assured("the peer's capacity cannot preserve every required lane");
            assert!(
                matches!(refusal.current_context(), TransportError::Http2StreamCapacity { minimum: actual, .. } if *actual == minimum)
            );
            quotas
                .negotiate(class, minimum)
                .assured("the declared minimum leaves every required lane usable");
            assert!(quotas.try_lease(probe).is_some());
        }
    }
}
