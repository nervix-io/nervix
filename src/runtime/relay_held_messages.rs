//! The message ranges a relay on this node can discard.
//!
//! Layer: data plane.
//! - **Owns.** Publication of admitted relay batches and capture of their ranges during DROP.
//! - **Depends on.** The relay message spans and the primitive boundary's atomic publication.
//! - **Must not know.** Graph placement, acknowledgement resolution, or the cluster's report.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns message ranges for batches held in a relay")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "each admitted physical batch publishes one range for its retained lifetime",
        key = "one relay fan-out on one node",
        bound = "one entry per admitted batch; immutable publications share unaffected entries"
    )
)]

use imbl::{OrdMap, OrdSet};
use nervix_primitives::time::uuid_v7;

use super::*;

/// How a relay handles batches that a dropping reader gives up.
#[derive(Debug, Clone)]
enum DepartureCapture {
    /// The relay is live; a dropping reader reports what it did not take itself.
    Open,
    /// A drop is destroying this relay together with its readers; collect what departing readers
    /// give up so the relay reports every batch once.
    Capturing(OrdSet<RelayMessageSpan>),
    /// Destruction already collected and reported everything the relay held.
    Discarded,
}

/// A relay's single publication of its currently held message ranges. Each batch the relay stored
/// has one entry here, shared by the readers on this node that have not taken it and by its
/// deliveries to other nodes that have not ended. A reader leaves this ownership when it takes the
/// batch.
#[derive(Debug)]
pub(super) struct RelayHeldMessages {
    origin: [u8; 16],
    next: AtomicU64,
    live: ArcSwapOption<OrdMap<u64, RelayMessageSpan>>,
    /// Opened while destroying this relay's dependent consumers, and closed as discarded once
    /// `discard` has taken every live and departed range.
    departures: ArcSwap<DepartureCapture>,
    /// The relay's line for what relays hold, resolved when the relay was bound. Each batch this
    /// relay holds counts in it for as long as its hold lives.
    held: nervix_execution::HeldLine,
    /// The relay's line for batches that wait for room in it, or for its owner on
    /// another node to take them.
    waiting: nervix_execution::HeldLine,
    /// The relay's account of the node's total, which every batch this relay takes counts in through
    /// its buffers' claim.
    pool: crate::runtime_schema::HeldArrowPool,
}

#[derive(Debug)]
pub(super) struct RelayMessageHold {
    owner: Arc<RelayHeldMessages>,
    ticket: u64,
    span: RelayMessageSpan,
    /// The batch's bytes in the relay's line for what relays hold, from the moment the relay stores
    /// it until the last reader on this node took it and its last delivery to another node ended.
    /// The total counts the batch's buffers through their claim.
    _held: nervix_execution::HeldBytes,
}

impl RelayHeldMessages {
    /// The message ranges of a relay that counts what it holds in `memory`.
    pub(super) fn new(memory: &nervix_execution::HeldMemory) -> Self {
        Self {
            origin: uuid_v7().into_bytes(),
            next: AtomicU64::new(0),
            live: ArcSwapOption::from(Some(StdArc::new(OrdMap::new()))),
            departures: ArcSwap::from_pointee(DepartureCapture::Open),
            held: memory.line(nervix_models::HeldMemoryHolder::Relays),
            waiting: memory.line(nervix_models::HeldMemoryHolder::WaitingForRoom),
            pool: crate::runtime_schema::HeldArrowPool::new(memory.clone()),
        }
    }

    /// The held memory this relay counts in, which work done for the relay alone counts in too.
    pub(super) fn memory(&self) -> &nervix_execution::HeldMemory {
        self.pool.memory()
    }

    /// The held memory this relay counts in, which work done for the relay alone counts in too.
    pub(super) fn memory(&self) -> &nervix_execution::HeldMemory {
        self.pool.memory()
    }

    /// Count `batch` as waiting for this relay to take it, until the returned guard is dropped:
    /// in the relay's line for what waits, and through its buffers in the total.
    pub(super) fn wait_for_room(&self, batch: &RelayRecordBatch) -> nervix_execution::HeldBytes {
        batch.claim_shared(&self.pool);
        self.waiting.hold_shared(batch.held_bytes())
    }

    /// Count `batch`'s buffers in the node's total as the relay is about to copy it into its part,
    /// unless a holder before the relay claimed them already: the copy shares the buffers claimed
    /// here. Whatever made the batch, the relay's content is in the total.
    pub(super) fn claim_borrowed(&self, batch: &RelayRecordBatch) {
        batch.claim_shared(&self.pool);
    }

    /// Admit a batch this node's owner of the relay takes, of `rows` messages carrying `bytes`.
    pub(super) fn admit_local(
        owner: &Arc<Self>,
        rows: u64,
        bytes: u64,
    ) -> Option<Arc<RelayMessageHold>> {
        let first = owner.reserve(rows);
        let span = RelayMessagePosition::new(owner.origin, first)
            .span(rows)
            .verified("the relay reserved the entire range");
        Self::publish(owner, first, span, bytes)
    }

    /// Admit a batch the relay's owner on another node routed here, carrying `bytes`.
    pub(super) fn admit_routed(
        owner: &Arc<Self>,
        span: RelayMessageSpan,
        bytes: u64,
    ) -> Option<Arc<RelayMessageHold>> {
        let ticket = owner.reserve(1);
        Self::publish(owner, ticket, span, bytes)
    }

    /// Reserves local entry positions and, for originating batches, their message identities.
    fn reserve(&self, rows: u64) -> u64 {
        self.next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(rows.max(1))
            })
            .assured("a relay incarnation cannot admit u64::MAX rows over its lifetime")
    }

    fn publish(
        owner: &Arc<Self>,
        ticket: u64,
        span: RelayMessageSpan,
        bytes: u64,
    ) -> Option<Arc<RelayMessageHold>> {
        let previous = owner.live.rcu(|current| {
            let ranges = current.as_ref()?;
            Some(StdArc::new(ranges.update(ticket, span)))
        });
        previous?;
        Some(Arc::new(RelayMessageHold {
            owner: owner.clone(),
            ticket,
            span,
            _held: owner.held.hold_shared(bytes),
        }))
    }

    pub(super) fn capture_departures(&self) {
        self.departures.rcu(|current| match current.as_ref() {
            DepartureCapture::Open => StdArc::new(DepartureCapture::Capturing(OrdSet::new())),
            DepartureCapture::Capturing(_) | DepartureCapture::Discarded => current.clone(),
        });
    }

    /// Close the live publication at relay destruction. A departing consumer records its span
    /// before returning its live hold, so it appears in at least one of these two readings.
    pub(super) fn discard(&self) -> Vec<RelayMessageSpan> {
        let live = self.live.rcu(|_| None);
        let departures = self
            .departures
            .rcu(|_| StdArc::new(DepartureCapture::Discarded));
        let mut spans = Vec::new();
        if let Some(live) = live {
            spans.extend(live.values().copied());
        }
        if let DepartureCapture::Capturing(departed) = departures.as_ref() {
            spans.extend(departed.iter().copied());
        }
        RelayMessageSpan::coalesce(&mut spans);
        spans
    }
}

impl RelayMessageHold {
    pub(super) fn first(&self) -> RelayMessagePosition {
        self.span.first()
    }

    /// Counts the `rows` messages after the first `taken` as a batch of their own, which carries
    /// `bytes`. Nothing once a drop destroyed the relay, which reported them already.
    pub(super) fn rest_after(&self, taken: u64, rows: u64, bytes: u64) -> Option<Arc<Self>> {
        let span = self
            .first()
            .offset(taken)
            .and_then(|first| first.span(rows))
            .verified("the rest of a batch lies within the range the batch was admitted with");
        RelayHeldMessages::admit_routed(&self.owner, span, bytes)
    }

    /// Divides this hold between `first`, the first rows of the batch it holds, and `rest`, the
    /// rows after them, so the relay lets go of each on its own. Each half's hold is published
    /// before this one ends, so a DROP finds every row held at any moment, and counts one it finds
    /// under two holds once. A relay that a DROP discarded meanwhile holds neither half: the DROP
    /// took in all their rows.
    pub(super) fn divide_between(&self, first: &mut RelayRecordBatch, rest: &mut RelayRecordBatch) {
        let first_rows = first.message_count();
        let start = self.span.first();
        let first_span = start
            .span(first_rows)
            .verified("the first rows lie within the range this hold covers");
        let rest_span = start
            .offset(first_rows)
            .and_then(|start| start.span(rest.message_count()))
            .verified("the rows after them end where the range this hold covers ends");
        first.relay_hold = self.publish_half(first_span, first.held_bytes());
        rest.relay_hold = self.publish_half(rest_span, rest.held_bytes());
    }

    /// Publishes a hold of `span`, one half of this hold's own range, whose rows carry `bytes`.
    fn publish_half(&self, span: RelayMessageSpan, bytes: u64) -> Option<Arc<Self>> {
        let ticket = self.owner.reserve(1);
        RelayHeldMessages::publish(&self.owner, ticket, span, bytes)
    }

    /// Records that a reader the relay's own drop destroys gave the messages up, so the relay
    /// reports them. Says whether a drop is destroying or has already destroyed the relay.
    pub(super) fn record_departure(&self) -> bool {
        let before = self.owner.departures.rcu(|current| match current.as_ref() {
            DepartureCapture::Open => current.clone(),
            DepartureCapture::Capturing(departed) => {
                StdArc::new(DepartureCapture::Capturing(departed.update(self.span)))
            }
            DepartureCapture::Discarded => current.clone(),
        });
        !matches!(before.as_ref(), DepartureCapture::Open)
    }
}

impl Drop for RelayMessageHold {
    fn drop(&mut self) {
        self.owner.live.rcu(|current| {
            let ranges = current.as_ref()?;
            Some(StdArc::new(ranges.without(&self.ticket)))
        });
    }
}
