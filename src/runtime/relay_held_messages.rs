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

use super::*;

/// A relay's single publication of its currently held message ranges. Each batch has one entry
/// here, shared by the owner or routed dispatch and all of its local consumer queues. A consumer
/// leaves this ownership when it takes the batch.
#[derive(Debug)]
pub(super) struct RelayHeldMessages {
    origin: [u8; 16],
    next: AtomicU64,
    live: ArcSwapOption<OrdMap<u64, RelayMessageSpan>>,
    /// Opened only while destroying this relay's dependent consumers. Its contents are the
    /// queued copies the consumers returned during that destruction.
    departures: ArcSwapOption<OrdSet<RelayMessageSpan>>,
}

#[derive(Debug)]
pub(super) struct RelayMessageHold {
    owner: Arc<RelayHeldMessages>,
    ticket: u64,
    span: RelayMessageSpan,
}

impl RelayHeldMessages {
    pub(super) fn new() -> Self {
        Self {
            origin: uuid::Uuid::now_v7().into_bytes(),
            next: AtomicU64::new(0),
            live: ArcSwapOption::from(Some(StdArc::new(OrdMap::new()))),
            departures: ArcSwapOption::empty(),
        }
    }

    pub(super) fn admit_local(owner: &Arc<Self>, rows: u64) -> Option<Arc<RelayMessageHold>> {
        let first = owner.reserve(rows);
        let span = RelayMessagePosition::new(owner.origin, first)
            .span(rows)
            .verified("the relay reserved the entire range");
        Self::publish(owner, first, span)
    }

    pub(super) fn admit_routed(
        owner: &Arc<Self>,
        span: RelayMessageSpan,
    ) -> Option<Arc<RelayMessageHold>> {
        let ticket = owner.reserve(1);
        Self::publish(owner, ticket, span)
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
        }))
    }

    pub(super) fn capture_departures(&self) {
        self.departures.rcu(|current| match current {
            Some(current) => Some(current.clone()),
            None => Some(StdArc::new(OrdSet::new())),
        });
    }

    /// Close the live publication at relay destruction. A departing consumer records its span
    /// before returning its live hold, so it appears in at least one of these two readings.
    pub(super) fn discard(&self) -> Vec<RelayMessageSpan> {
        let live = self.live.rcu(|_| None);
        let departures = self.departures.rcu(|_| None);
        let mut spans = Vec::new();
        if let Some(live) = live {
            spans.extend(live.values().copied());
        }
        if let Some(departures) = departures {
            spans.extend(departures.iter().copied());
        }
        RelayMessageSpan::coalesce(&mut spans);
        spans
    }
}

impl RelayMessageHold {
    pub(super) fn first(&self) -> RelayMessagePosition {
        self.span.first()
    }

    pub(super) fn record_departure(&self) {
        self.owner.departures.rcu(|current| {
            let departed = current.as_ref()?;
            Some(StdArc::new(departed.update(self.span)))
        });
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
