//! How one connection's HTTP/2 stream capacity is partitioned between its reserved classes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** HTTP/2 builder settings and the stream-slot partition each traffic class runs under,
//!   the reserved subquotas inside the management, commands, replication and bulk partitions, the
//!   leases taken from them, and the drain that takes every slot back when a connection retires.
//! - **Depends on.** The traffic classes and the reserved request subquotas they are divided by.
//! - **Must not know.** Connection lifetime, request dispatch, or what any message means.
//!
//! Every partition is checked against its class capacity at compile time, so a reserved class can
//! never be given capacity the connection does not have and the shared remainder is always what
//! the reservations leave behind.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_primitives::sync::atomic::{AtomicBool, Ordering};

use super::*;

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
        reason = "retained stream quotas are charged for each admitted request"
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
        reason = "a retained stream partition admits and drains stream slots for recurring \
                  requests"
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
    shared_capacity: usize,
    shared: StdArc<Semaphore>,
    discovery: StdArc<Semaphore>,
    liveness: StdArc<Semaphore>,
    progress: StdArc<Semaphore>,
    admission: StdArc<Semaphore>,
    cancellation: StdArc<Semaphore>,
    acknowledgements: StdArc<Semaphore>,
}

/// A command keeps its slot until its answer arrives, and some commands are answered only after
/// the node that answers them has sent a command of its own. Two nodes that wait for each other's
/// answers would then hold every slot either of them needs, so each kind of command that others
/// wait for has slots those others cannot take:
///
/// 1. A claim on a processor's or a relay's state may wait for an activity report.
/// 2. A placement may wait for a claim on another partition, and a report for what the owner tells
///    its followers. Both are shared.
/// 3. A claim on another partition may wait for what that partition's owner tells its followers.
/// 4. A follower takes a complete table only after it has fetched the table's pages.
///
/// A backup that reserves staging room may wait for every kind above: whoever holds the room gives
/// it back once its own operation ends, and that operation may send any of them. No command waits
/// for a reservation.
///
/// So no command waits for a slot that one of its own kind or of a kind above it holds, but for the
/// single request of a stopping node that the interconnect chapter names. The release of a
/// processor's branch does wait for others of its kind: the branch's last output needs room that the
/// next processor makes once its own claim is answered. All of these releases to a peer share one
/// stream, and so one slot, which leaves none of them waiting for a slot. A backup's reservation can
/// wait for another backup's, but only on a node behind those it already has room on.
struct CommandsStreamSlotQuotas {
    shared_capacity: usize,
    shared: StdArc<Semaphore>,
    state_claim: StdArc<Semaphore>,
    branch_claim: StdArc<Semaphore>,
    branch_publication: StdArc<Semaphore>,
    branch_table: StdArc<Semaphore>,
    staging_room: StdArc<Semaphore>,
}

struct BulkStreamSlotQuotas {
    shared_capacity: usize,
    shared: StdArc<Semaphore>,
    resource: StdArc<Semaphore>,
    snapshot: StdArc<Semaphore>,
}

/// The one ordered append stream a leader keeps open to a follower reserves its own slot, so the
/// ownership handoff requests that share this pool are never held behind it.
struct ReplicationStreamSlotQuotas {
    shared_capacity: usize,
    shared: StdArc<Semaphore>,
    append: StdArc<Semaphore>,
}

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter gives a commands connection 32 shared streams beside \
                  the ones it reserves"
    )
)]
pub(crate) const COMMANDS_SHARED_STREAMS: usize = 32;
/// As many as the shared streams, which these claims used to share with everything they wait for,
/// so that reserving them slows no claim.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves as many command streams for the claims on a \
                  processor's or a relay's state as it shares"
    )
)]
pub(crate) const COMMANDS_STATE_CLAIM_STREAMS: usize = COMMANDS_SHARED_STREAMS;
/// As many as the shared streams, so that every placement of a full connection may need a claim of
/// its own at once.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves as many command streams for the claims of one \
                  partition's owner on another as it shares"
    )
)]
const COMMANDS_BRANCH_CLAIM_STREAMS: usize = COMMANDS_SHARED_STREAMS;
/// As many as the shared streams, so that every placement of a full connection may be told to the
/// followers of its partition at once.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves as many command streams for what a \
                  partition's owner tells its followers as it shares"
    )
)]
const COMMANDS_BRANCH_PUBLICATION_STREAMS: usize = COMMANDS_SHARED_STREAMS;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a table page must progress while shared command streams hold branch places"
    )
)]
const COMMANDS_BRANCH_TABLE_STREAMS: usize = 1;
/// Few, because only a backup that met a full staging area reserves room, on one node at a time.
/// While every one of these streams waits, the next backup waits for a stream instead of for room.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 4 of a commands connection's stream slots for \
                  the staging room backups reserve on the peer"
    )
)]
const COMMANDS_STAGING_ROOM_STREAMS: usize = 4;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a commands connection reserves the sum of its subquotas, and the interconnect \
                  chapter refuses a peer stream limit that cannot hold them beside shared traffic"
    )
)]
const COMMANDS_RESERVED_STREAMS: usize = COMMANDS_STATE_CLAIM_STREAMS
    + COMMANDS_BRANCH_CLAIM_STREAMS
    + COMMANDS_BRANCH_PUBLICATION_STREAMS
    + COMMANDS_BRANCH_TABLE_STREAMS
    + COMMANDS_STAGING_ROOM_STREAMS;
const _: () = assert!(
    COMMANDS_SHARED_STREAMS + COMMANDS_RESERVED_STREAMS
        == PoolClass::Commands.stream_slots_per_connection(),
    "command stream subquotas must exactly partition the HTTP/2 stream capacity",
);
const _: () = assert!(
    COMMANDS_STATE_CLAIM_STREAMS > 0
        && COMMANDS_BRANCH_CLAIM_STREAMS > 0
        && COMMANDS_BRANCH_PUBLICATION_STREAMS > 0
        && COMMANDS_BRANCH_TABLE_STREAMS > 0
        && COMMANDS_STAGING_ROOM_STREAMS > 0,
    "every command another one waits for must have a stream the other cannot take",
);

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter's pool layout gives a management connection 64 \
                  streams, which this partition divides"
    )
)]
const MANAGEMENT_TOTAL_STREAMS: usize = PoolClass::Management.stream_slots_per_connection();
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 4 of a management connection's stream slots \
                  for discovery"
    )
)]
pub(crate) const MANAGEMENT_DISCOVERY_STREAMS: usize = 4;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 8 of a management connection's stream slots \
                  for application liveness"
    )
)]
const MANAGEMENT_LIVENESS_STREAMS: usize = 8;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 8 of a management connection's stream slots \
                  for progress reports and relay status"
    )
)]
pub(crate) const MANAGEMENT_PROGRESS_STREAMS: usize = 8;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 4 of a management connection's stream slots \
                  for runtime and relay admission"
    )
)]
const MANAGEMENT_ADMISSION_STREAMS: usize = 4;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 4 of a management connection's stream slots \
                  for relay cancellation"
    )
)]
pub(crate) const MANAGEMENT_CANCELLATION_STREAMS: usize = 4;
/// A node keeps one acknowledgement stream open to each peer, and opens its replacement while the
/// connection still closes a stream that broke.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one acknowledgement stream per peer, and its replacement while the previous \
                  generation closes"
    )
)]
const MANAGEMENT_ACKNOWLEDGEMENT_STREAMS: usize = 2;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a management connection reserves the sum of its subquotas, and the interconnect \
                  chapter refuses a peer stream limit that cannot hold them beside shared traffic"
    )
)]
const MANAGEMENT_RESERVED_STREAMS: usize = MANAGEMENT_DISCOVERY_STREAMS
    + MANAGEMENT_LIVENESS_STREAMS
    + MANAGEMENT_PROGRESS_STREAMS
    + MANAGEMENT_ADMISSION_STREAMS
    + MANAGEMENT_CANCELLATION_STREAMS
    + MANAGEMENT_ACKNOWLEDGEMENT_STREAMS;
const _: () = assert!(
    MANAGEMENT_RESERVED_STREAMS < MANAGEMENT_TOTAL_STREAMS,
    "reserved management stream quotas must leave shared capacity",
);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter shares the 34 management stream slots the reserved \
                  subquotas leave"
    )
)]
pub(crate) const MANAGEMENT_SHARED_STREAMS: usize =
    MANAGEMENT_TOTAL_STREAMS - MANAGEMENT_RESERVED_STREAMS;
const _: () = assert!(
    MANAGEMENT_SHARED_STREAMS + MANAGEMENT_RESERVED_STREAMS == MANAGEMENT_TOTAL_STREAMS,
    "management stream subquotas must exactly partition the HTTP/2 stream capacity",
);
const _: () = assert!(
    MANAGEMENT_DISCOVERY_STREAMS > 0
        && MANAGEMENT_LIVENESS_STREAMS > 0
        && MANAGEMENT_PROGRESS_STREAMS > 0
        && MANAGEMENT_ADMISSION_STREAMS > 0
        && MANAGEMENT_CANCELLATION_STREAMS > 0
        && MANAGEMENT_ACKNOWLEDGEMENT_STREAMS > 0,
    "every reserved management stream class must have capacity",
);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter's pool layout gives a replication connection 8 \
                  streams, which this partition divides"
    )
)]
const REPLICATION_TOTAL_STREAMS: usize = PoolClass::Replication.stream_slots_per_connection();
/// One live append stream per follower, and room for its replacement while the live one is still
/// being torn down.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one active ordered append stream and one replacement are independently retained \
                  per follower"
    )
)]
const REPLICATION_APPEND_STREAMS: usize = 2;
const _: () = assert!(
    REPLICATION_APPEND_STREAMS > 0 && REPLICATION_APPEND_STREAMS < REPLICATION_TOTAL_STREAMS,
    "the reserved append stream quota must leave shared replication capacity",
);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter shares the 6 replication stream slots the 2 append \
                  slots leave"
    )
)]
pub(crate) const REPLICATION_SHARED_STREAMS: usize =
    REPLICATION_TOTAL_STREAMS - REPLICATION_APPEND_STREAMS;
const _: () = assert!(
    REPLICATION_SHARED_STREAMS + REPLICATION_APPEND_STREAMS == REPLICATION_TOTAL_STREAMS,
    "replication stream subquotas must exactly partition the HTTP/2 stream capacity",
);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter's pool layout gives a bulk connection 4 streams, which \
                  this partition divides"
    )
)]
const BULK_TOTAL_STREAMS: usize = PoolClass::Bulk.stream_slots_per_connection();
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 2 of a bulk connection's stream slots for \
                  resources"
    )
)]
const BULK_RESOURCE_STREAMS: usize = 2;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter reserves 1 of a bulk connection's stream slots for \
                  snapshots"
    )
)]
pub(crate) const BULK_SNAPSHOT_STREAMS: usize = 1;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a bulk connection reserves its resource and snapshot subquotas, and the \
                  interconnect chapter refuses a peer stream limit that cannot hold them beside \
                  shared traffic"
    )
)]
const BULK_RESERVED_STREAMS: usize = BULK_RESOURCE_STREAMS + BULK_SNAPSHOT_STREAMS;
const _: () = assert!(
    BULK_RESERVED_STREAMS < BULK_TOTAL_STREAMS,
    "reserved bulk stream quotas must leave shared capacity",
);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter leaves 1 bulk stream slot for other bulk work, which \
                  backup section fetches use"
    )
)]
const BULK_SHARED_STREAMS: usize = BULK_TOTAL_STREAMS - BULK_RESERVED_STREAMS;
const _: () = assert!(
    BULK_SHARED_STREAMS + BULK_RESERVED_STREAMS == BULK_TOTAL_STREAMS,
    "bulk stream subquotas must exactly partition the HTTP/2 stream capacity",
);

impl StreamSlotQuotas {
    pub(super) fn new(class: PoolClass) -> Self {
        Self {
            inner: Arc::new(StreamSlotQuotasInner {
                draining: AtomicBool::new(false),
                partition: StreamSlotPartition::new(class),
                capacity: class.stream_slots_per_connection(),
            }),
        }
    }

    /// Apply the peer's initial SETTINGS after the binding reply and before publication.
    /// Only shared capacity shrinks; every reserved traffic class keeps its guaranteed slots.
    pub(super) fn negotiate(
        &mut self,
        class: PoolClass,
        peer_limit: usize,
    ) -> Result<(), Report<TransportError>> {
        let inner = Arc::get_mut(&mut self.inner)
            .verified("binding owns the unpublished stream partition exclusively");
        let (shared, shared_capacity, reserved) = match &mut inner.partition {
            StreamSlotPartition::Management(quotas) => (
                &quotas.shared,
                &mut quotas.shared_capacity,
                MANAGEMENT_RESERVED_STREAMS,
            ),
            StreamSlotPartition::Commands(quotas) => (
                &quotas.shared,
                &mut quotas.shared_capacity,
                COMMANDS_RESERVED_STREAMS,
            ),
            StreamSlotPartition::Replication(quotas) => (
                &quotas.shared,
                &mut quotas.shared_capacity,
                REPLICATION_APPEND_STREAMS,
            ),
            StreamSlotPartition::Bulk(quotas) => (
                &quotas.shared,
                &mut quotas.shared_capacity,
                BULK_RESERVED_STREAMS,
            ),
            StreamSlotPartition::Shared { slots, capacity } => (&*slots, capacity, 0),
        };
        let minimum = reserved + 1;
        if peer_limit < minimum {
            return Err(Report::new(TransportError::Http2StreamCapacity {
                class,
                advertised: peer_limit,
                minimum,
            }));
        }
        let capacity = peer_limit.min(inner.capacity);
        let remaining = capacity - reserved;
        let removed = *shared_capacity - remaining;
        let removed = u32::try_from(removed)
            .assured("the local stream partition fits HTTP/2's setting width");
        if removed > 0 {
            shared
                .try_acquire_many(removed)
                .verified("no stream leases exist before the binding is published")
                .forget();
        }
        *shared_capacity = remaining;
        inner.capacity = capacity;
        Ok(())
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

    /// Stream slots currently leased on this connection: its class capacity, less what its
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
    fn new(class: PoolClass) -> Self {
        if class == PoolClass::Management {
            return Self::Management(ManagementStreamSlotQuotas {
                shared_capacity: MANAGEMENT_SHARED_STREAMS,
                shared: StdArc::new(Semaphore::new(MANAGEMENT_SHARED_STREAMS)),
                discovery: StdArc::new(Semaphore::new(MANAGEMENT_DISCOVERY_STREAMS)),
                liveness: StdArc::new(Semaphore::new(MANAGEMENT_LIVENESS_STREAMS)),
                progress: StdArc::new(Semaphore::new(MANAGEMENT_PROGRESS_STREAMS)),
                admission: StdArc::new(Semaphore::new(MANAGEMENT_ADMISSION_STREAMS)),
                cancellation: StdArc::new(Semaphore::new(MANAGEMENT_CANCELLATION_STREAMS)),
                acknowledgements: StdArc::new(Semaphore::new(MANAGEMENT_ACKNOWLEDGEMENT_STREAMS)),
            });
        }
        if class == PoolClass::Commands {
            return Self::Commands(CommandsStreamSlotQuotas {
                shared_capacity: COMMANDS_SHARED_STREAMS,
                shared: StdArc::new(Semaphore::new(COMMANDS_SHARED_STREAMS)),
                state_claim: StdArc::new(Semaphore::new(COMMANDS_STATE_CLAIM_STREAMS)),
                branch_claim: StdArc::new(Semaphore::new(COMMANDS_BRANCH_CLAIM_STREAMS)),
                branch_publication: StdArc::new(Semaphore::new(
                    COMMANDS_BRANCH_PUBLICATION_STREAMS,
                )),
                branch_table: StdArc::new(Semaphore::new(COMMANDS_BRANCH_TABLE_STREAMS)),
                staging_room: StdArc::new(Semaphore::new(COMMANDS_STAGING_ROOM_STREAMS)),
            });
        }
        if class == PoolClass::Replication {
            return Self::Replication(ReplicationStreamSlotQuotas {
                shared_capacity: REPLICATION_SHARED_STREAMS,
                shared: StdArc::new(Semaphore::new(REPLICATION_SHARED_STREAMS)),
                append: StdArc::new(Semaphore::new(REPLICATION_APPEND_STREAMS)),
            });
        }
        if class == PoolClass::Bulk {
            return Self::Bulk(BulkStreamSlotQuotas {
                shared_capacity: BULK_SHARED_STREAMS,
                shared: StdArc::new(Semaphore::new(BULK_SHARED_STREAMS)),
                resource: StdArc::new(Semaphore::new(BULK_RESOURCE_STREAMS)),
                snapshot: StdArc::new(Semaphore::new(BULK_SNAPSHOT_STREAMS)),
            });
        }
        Self::Shared {
            capacity: class.stream_slots_per_connection(),
            slots: StdArc::new(Semaphore::new(class.stream_slots_per_connection())),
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
            RequestSubquota::BranchClaim => Some(&self.branch_claim),
            RequestSubquota::BranchPublication => Some(&self.branch_publication),
            RequestSubquota::BranchTable => Some(&self.branch_table),
            RequestSubquota::StagingRoom => Some(&self.staging_room),
            RequestSubquota::Append
            | RequestSubquota::Resource
            | RequestSubquota::Snapshot
            | RequestSubquota::Discovery
            | RequestSubquota::Liveness
            | RequestSubquota::Progress
            | RequestSubquota::Admission
            | RequestSubquota::Cancellation
            | RequestSubquota::Acknowledgements => None,
        }
    }

    async fn drain(&self) {
        let quotas = [
            (RequestSubquota::Shared, self.shared_capacity),
            (RequestSubquota::StateClaim, COMMANDS_STATE_CLAIM_STREAMS),
            (RequestSubquota::BranchClaim, COMMANDS_BRANCH_CLAIM_STREAMS),
            (
                RequestSubquota::BranchPublication,
                COMMANDS_BRANCH_PUBLICATION_STREAMS,
            ),
            (RequestSubquota::BranchTable, COMMANDS_BRANCH_TABLE_STREAMS),
            (RequestSubquota::StagingRoom, COMMANDS_STAGING_ROOM_STREAMS),
        ];
        let mut drained = Vec::with_capacity(quotas.len());
        for (subquota, capacity) in quotas {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the commands drain list names only commands subquotas");
            drained.push(drain_quota(subquota, capacity, quota).await);
        }
    }
}

impl ManagementStreamSlotQuotas {
    fn available(&self) -> usize {
        available_permits([
            &self.shared,
            &self.discovery,
            &self.liveness,
            &self.progress,
            &self.admission,
            &self.cancellation,
            &self.acknowledgements,
        ])
    }

    fn for_subquota(&self, subquota: RequestSubquota) -> Option<&StdArc<Semaphore>> {
        match subquota {
            RequestSubquota::Shared => Some(&self.shared),
            RequestSubquota::Discovery => Some(&self.discovery),
            RequestSubquota::Liveness => Some(&self.liveness),
            RequestSubquota::Progress => Some(&self.progress),
            RequestSubquota::Admission => Some(&self.admission),
            RequestSubquota::Cancellation => Some(&self.cancellation),
            RequestSubquota::Acknowledgements => Some(&self.acknowledgements),
            RequestSubquota::Append
            | RequestSubquota::Resource
            | RequestSubquota::Snapshot
            | RequestSubquota::BranchTable
            | RequestSubquota::BranchPublication
            | RequestSubquota::BranchClaim
            | RequestSubquota::StateClaim
            | RequestSubquota::StagingRoom => None,
        }
    }

    async fn drain(&self) {
        let quotas = [
            (RequestSubquota::Shared, self.shared_capacity),
            (RequestSubquota::Discovery, MANAGEMENT_DISCOVERY_STREAMS),
            (RequestSubquota::Liveness, MANAGEMENT_LIVENESS_STREAMS),
            (RequestSubquota::Progress, MANAGEMENT_PROGRESS_STREAMS),
            (RequestSubquota::Admission, MANAGEMENT_ADMISSION_STREAMS),
            (
                RequestSubquota::Cancellation,
                MANAGEMENT_CANCELLATION_STREAMS,
            ),
            (
                RequestSubquota::Acknowledgements,
                MANAGEMENT_ACKNOWLEDGEMENT_STREAMS,
            ),
        ];
        let mut drained = Vec::with_capacity(quotas.len());
        for (subquota, capacity) in quotas {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the management drain list names only management subquotas");
            let permit = drain_quota(subquota, capacity, quota).await;
            drained.push(permit);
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
            RequestSubquota::Resource
            | RequestSubquota::Snapshot
            | RequestSubquota::Discovery
            | RequestSubquota::Liveness
            | RequestSubquota::Progress
            | RequestSubquota::Admission
            | RequestSubquota::Cancellation
            | RequestSubquota::Acknowledgements
            | RequestSubquota::BranchTable
            | RequestSubquota::BranchPublication
            | RequestSubquota::BranchClaim
            | RequestSubquota::StateClaim
            | RequestSubquota::StagingRoom => None,
        }
    }

    async fn drain(&self) {
        let quotas = [
            (RequestSubquota::Shared, self.shared_capacity),
            (RequestSubquota::Append, REPLICATION_APPEND_STREAMS),
        ];
        let mut drained = Vec::with_capacity(quotas.len());
        for (subquota, capacity) in quotas {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the replication drain list names only replication subquotas");
            let permit = drain_quota(subquota, capacity, quota).await;
            drained.push(permit);
        }
    }
}

impl BulkStreamSlotQuotas {
    fn available(&self) -> usize {
        available_permits([&self.shared, &self.resource, &self.snapshot])
    }

    fn for_subquota(&self, subquota: RequestSubquota) -> Option<&StdArc<Semaphore>> {
        match subquota {
            RequestSubquota::Shared => Some(&self.shared),
            RequestSubquota::Resource => Some(&self.resource),
            RequestSubquota::Snapshot => Some(&self.snapshot),
            RequestSubquota::Append
            | RequestSubquota::Discovery
            | RequestSubquota::Liveness
            | RequestSubquota::Progress
            | RequestSubquota::Admission
            | RequestSubquota::Cancellation
            | RequestSubquota::Acknowledgements
            | RequestSubquota::BranchTable
            | RequestSubquota::BranchPublication
            | RequestSubquota::BranchClaim
            | RequestSubquota::StateClaim
            | RequestSubquota::StagingRoom => None,
        }
    }

    async fn drain(&self) {
        let quotas = [
            (RequestSubquota::Shared, self.shared_capacity),
            (RequestSubquota::Resource, BULK_RESOURCE_STREAMS),
            (RequestSubquota::Snapshot, BULK_SNAPSHOT_STREAMS),
        ];
        let mut drained = Vec::with_capacity(quotas.len());
        for (subquota, capacity) in quotas {
            nervix_primitives::task::consume_budget().await;
            let quota = self
                .for_subquota(subquota)
                .assured("the bulk drain list names only bulk subquotas");
            let permit = drain_quota(subquota, capacity, quota).await;
            drained.push(permit);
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
        .assured("a connection's stream slots are at most a few hundred")
        .max(MIN_REMEMBERED_RESET_STREAMS)
}

pub(super) fn configure_client_builder(
    builder: &mut client::Builder,
    state: &super::TransportState,
    class: PoolClass,
) -> Result<(), Report<TransportError>> {
    let stream_slots = class.stream_slots_per_connection();
    let streams = u32::try_from(stream_slots).map_err(|_| TransportError::InvalidOptions {
        reason: "pool stream slots exceed the HTTP/2 setting width".to_string(),
    })?;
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
        .max_local_error_reset_streams(Some(RESET_LIMIT))
        .max_pending_accept_reset_streams(RESET_LIMIT)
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
) -> Result<(), Report<TransportError>> {
    let stream_slots = PoolClass::MOST_STREAM_SLOTS_PER_CONNECTION;
    let streams = u32::try_from(stream_slots).map_err(|_| TransportError::InvalidOptions {
        reason: "pool stream slots exceed the HTTP/2 setting width".to_string(),
    })?;
    builder
        .initial_window_size(options.initial_stream_window_bytes)
        .initial_connection_window_size(options.initial_connection_window_bytes)
        .max_frame_size(
            u32::try_from(BODY_CHUNK_BYTES).assured("the default HTTP/2 frame fits u32"),
        )
        .max_header_list_size(options.max_header_bytes)
        .header_table_size(HEADER_TABLE_BYTES)
        .max_concurrent_streams(streams)
        .max_local_error_reset_streams(Some(RESET_LIMIT))
        .max_pending_accept_reset_streams(RESET_LIMIT)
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
    async fn a_negotiated_partition_retains_reserves_and_drains_its_actual_capacity() {
        let mut quotas = StreamSlotQuotas::new(PoolClass::Management);
        quotas
            .negotiate(PoolClass::Management, MANAGEMENT_RESERVED_STREAMS + 2)
            .assured("the advertised streams hold every reserve and two shared requests");
        let first = quotas
            .try_lease(RequestSubquota::Shared)
            .assured("first shared slot");
        let second = quotas
            .try_lease(RequestSubquota::Shared)
            .assured("second shared slot");
        assert!(quotas.try_lease(RequestSubquota::Shared).is_none());
        let liveness = quotas
            .try_lease(RequestSubquota::Liveness)
            .assured("full shared capacity preserves liveness");
        let cancellation = quotas
            .try_lease(RequestSubquota::Cancellation)
            .assured("full shared capacity preserves cancellation");
        assert_eq!(quotas.leased(), 4);
        let drain = quotas.drain();
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(
            quotas
                .try_lease(RequestSubquota::Acknowledgements)
                .is_none()
        );
        drop((first, second, liveness, cancellation));
        assert!(futures_util::poll!(&mut drain).is_ready());
        assert!(quotas.try_lease(RequestSubquota::Shared).is_none());
    }

    #[test]
    fn a_peer_cannot_consume_the_minimum_reserved_partition() {
        for (class, minimum) in [
            (PoolClass::Management, MANAGEMENT_RESERVED_STREAMS + 1),
            (PoolClass::Commands, COMMANDS_RESERVED_STREAMS + 1),
            (PoolClass::Replication, REPLICATION_APPEND_STREAMS + 1),
            (PoolClass::Bulk, BULK_RESERVED_STREAMS + 1),
        ] {
            let mut quotas = StreamSlotQuotas::new(class);
            let refusal = quotas
                .negotiate(class, minimum - 1)
                .err()
                .assured("the peer's capacity cannot preserve every traffic class");
            assert!(
                matches!(refusal.current_context(), TransportError::Http2StreamCapacity { minimum: actual, .. } if *actual == minimum)
            );
            quotas
                .negotiate(class, minimum)
                .assured("the declared minimum leaves shared capacity");
            assert!(quotas.try_lease(RequestSubquota::Shared).is_some());
        }
    }
}
