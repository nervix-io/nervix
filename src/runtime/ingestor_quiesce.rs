//! Ingestor quiescence and retained-input ownership.
//!
//! Layer: data plane.
//! - **Owns.** In-memory quiescence causes, bounded retained payloads and intake decisions.
//! - **Depends on.** Typed ingestor policy, observed input timestamps and runtime task handles.
//! - **Must not know.** Plexus parsing, consensus decisions or persisted payload state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "ingestor control and readiness publication are installed or withdrawn with the \
                  exact ingestor instance"
    )
)]

use std::future::Future;

use bytes::Bytes;
use nervix_connector::{
    IngestMetadataRow, IngestRowHeaders, RetainedIngestHeaders, RetainedIngestMetadata,
};
use nervix_models::{EndpointPauseResponse, parse_duration_text};

use super::{
    endpoint_acknowledgement::{EndpointAdmissionRefusal, EndpointRequestCapacity},
    endpoint_pause::{EndpointPauseId, EndpointPauseReply, EndpointPauseWait},
    *,
};
use crate::runtime_drain_count::DrainCount;

#[path = "ingestor_quiesce_buffer.rs"]
mod retention;
use retention::{DeliveryEnd, IngestorQuiesceBuffer, RetainedDelivery, RetentionOverflow};

#[path = "source_readiness.rs"]
mod readiness;
pub(in crate::runtime) use readiness::IngestorInstanceReadiness;

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::IntoStaticStr)]
pub(in crate::runtime) enum IngestorQuiesceCause {
    #[strum(serialize = "entity hold")]
    EntityHold,
    #[strum(serialize = "ownership handoff")]
    OwnershipHandoff,
    /// An `ALTER` is removing this instance or moving it off this node: disable quiesce buffering,
    /// drain any retained and broker-pushed messages into the still-running graph, and leave the
    /// broker subscription before surviving instances pause.
    #[strum(serialize = "departing unit")]
    DepartingUnit,
    #[strum(serialize = "domain pause")]
    DomainPause,
    #[strum(serialize = "memory pressure")]
    MemoryPressure,
    #[strum(serialize = "shutdown")]
    Shutdown,
    /// The domain is stopping: intake ends whatever the ingestor's `ON QUIESCE` declares, and the
    /// work already admitted finishes.
    #[strum(serialize = "domain stop")]
    DomainStop,
}

/// How an ingestor's quiesce ended for good, which decides what becomes of a request it still held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum IngestorQuiesceEnd {
    /// The ingestor stopped, as with its domain or its node. It still exists and never got what
    /// this quiesce held, so whoever sent that has to send it again.
    Stopped,
    /// The ingestor gave its input up: a statement dropped it, or made it read another kind of
    /// input. Nothing is owed to it any more, so the ingestors that still read the input decide
    /// without it.
    InputRetired,
}

impl IngestorQuiesceCause {
    pub(super) fn as_str(self) -> &'static str {
        self.into()
    }

    /// Whether this cause stops new intake whatever the ingestor's `ON QUIESCE` mode declares.
    ///
    /// An ownership handoff and a graceful shutdown both complete the work an ingestor already
    /// admitted and admit nothing further: polling and endpoint admission stop, a payload already
    /// received still dispatches, and no quiesce buffer or drop policy acts on their behalf.
    fn stops_intake_regardless_of_mode(self) -> bool {
        match self {
            Self::OwnershipHandoff | Self::DepartingUnit | Self::Shutdown | Self::DomainStop => {
                true
            }
            Self::EntityHold | Self::DomainPause | Self::MemoryPressure => false,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct IngestorQuiesceReasons {
    entity_holds: usize,
    ownership_handoffs: usize,
    departing_units: usize,
    domain_pause: bool,
    memory_pressure: bool,
    shutdown: bool,
    domain_stop: bool,
}

impl IngestorQuiesceReasons {
    fn active(&self) -> Option<IngestorQuiesceCause> {
        if self.shutdown {
            Some(IngestorQuiesceCause::Shutdown)
        } else if self.ownership_handoffs > 0 {
            Some(IngestorQuiesceCause::OwnershipHandoff)
        } else if self.departing_units > 0 {
            Some(IngestorQuiesceCause::DepartingUnit)
        } else if self.domain_stop {
            Some(IngestorQuiesceCause::DomainStop)
        } else if self.memory_pressure {
            Some(IngestorQuiesceCause::MemoryPressure)
        } else if self.domain_pause {
            Some(IngestorQuiesceCause::DomainPause)
        } else if self.entity_holds > 0 {
            Some(IngestorQuiesceCause::EntityHold)
        } else {
            None
        }
    }

    fn engage(&mut self, cause: IngestorQuiesceCause) {
        match cause {
            IngestorQuiesceCause::EntityHold => {
                self.entity_holds = self.entity_holds.checked_add(1).assured(
                    "a quiesce reason is held once per live entity hold, which is bounded by the \
                     entities resident on this node",
                );
            }
            IngestorQuiesceCause::OwnershipHandoff => {
                self.ownership_handoffs = self.ownership_handoffs.checked_add(1).assured(
                    "a quiesce reason is held once per live ownership handoff, which is bounded \
                     by the entities resident on this node",
                );
            }
            IngestorQuiesceCause::DepartingUnit => {
                self.departing_units = self.departing_units.checked_add(1).assured(
                    "a quiesce reason is held once per live departing-unit hold, which is bounded \
                     by the entities resident on this node",
                );
            }
            IngestorQuiesceCause::DomainPause => self.domain_pause = true,
            IngestorQuiesceCause::MemoryPressure => self.memory_pressure = true,
            IngestorQuiesceCause::Shutdown => self.shutdown = true,
            IngestorQuiesceCause::DomainStop => self.domain_stop = true,
        }
    }

    fn release(&mut self, cause: IngestorQuiesceCause) -> bool {
        match cause {
            IngestorQuiesceCause::EntityHold => {
                self.entity_holds = self.entity_holds.checked_sub(1).verified(
                    "the entity gate hold that engaged this control is released once, by the one \
                     caller that took it out of the hold map",
                );
                true
            }
            IngestorQuiesceCause::OwnershipHandoff => {
                self.ownership_handoffs = self.ownership_handoffs.checked_sub(1).verified(
                    "the entity gate hold that engaged this control is released once, by the one \
                     caller that took it out of the hold map",
                );
                true
            }
            IngestorQuiesceCause::DepartingUnit => {
                self.departing_units = self.departing_units.checked_sub(1).verified(
                    "the departing-unit hold that engaged this control is released once, by the \
                     one caller that took it out of the hold map",
                );
                true
            }
            IngestorQuiesceCause::DomainPause => std::mem::take(&mut self.domain_pause),
            IngestorQuiesceCause::MemoryPressure => std::mem::take(&mut self.memory_pressure),
            IngestorQuiesceCause::Shutdown => std::mem::take(&mut self.shutdown),
            IngestorQuiesceCause::DomainStop => std::mem::take(&mut self.domain_stop),
        }
    }
}

#[derive(Debug, Clone)]
struct IngestorQuiesceModes {
    active: IngestQuiesceMode,
    pending: Option<IngestQuiesceMode>,
    active_supported_by_connector: bool,
}

/// How a quiesced ingestor treats intake and the payloads that still reach it.
///
/// Each variant settles polling, endpoint admission and intake together, so those verdicts cannot
/// disagree and reading any of them is a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor task checks its retained quiesce state before each admitted \
                  payload or poll"
    )
)]
enum IngestorQuiesceHandling {
    /// The ingestor stops taking payloads, and a payload it already received still dispatches.
    Suspend,
    /// The ingestor stops taking payloads, and a payload that still arrives is shed: an endpoint
    /// rejects it and any other ingestor drops it.
    SuspendAndShed,
    /// Polls stop and every payload that arrives is shed, an endpoint rejecting it with
    /// `retry_after`.
    Shed { retry_after: Option<Duration> },
    /// Every payload that arrives is dropped.
    Drop,
    /// Every payload that arrives is rejected with `retry_after`.
    Reject { retry_after: Option<Duration> },
    /// Payloads are retained per instance within `max_size` bytes, applying `overflow` when full.
    Buffer {
        max_size: usize,
        overflow: IngestQuiesceOverflow,
    },
    /// Endpoint payloads are retained per instance within `max_size` bytes and rejected once full.
    EndpointBuffer {
        max_size: usize,
        response: EndpointPauseResponse,
    },
}

impl IngestorQuiesceHandling {
    fn new(cause: IngestorQuiesceCause, modes: &IngestorQuiesceModes) -> Self {
        if cause.stops_intake_regardless_of_mode() {
            return Self::Suspend;
        }
        if !modes.active_supported_by_connector {
            return Self::SuspendAndShed;
        }
        if cause == IngestorQuiesceCause::MemoryPressure {
            return Self::under_memory_pressure(&modes.active);
        }
        Self::declared_by(&modes.active)
    }

    /// Memory pressure never adds buffered bytes. A suspended ingestor stays suspended, and every
    /// other mode sheds what arrives, keeping the retry delay a `REJECT` declares.
    fn under_memory_pressure(active: &IngestQuiesceMode) -> Self {
        match active {
            IngestQuiesceMode::Suspend => Self::SuspendAndShed,
            IngestQuiesceMode::Reject { retry_after } => Self::Shed {
                retry_after: quiesce_retry_after(retry_after),
            },
            IngestQuiesceMode::Buffer { .. }
            | IngestQuiesceMode::Drop
            | IngestQuiesceMode::EndpointBuffer { .. } => Self::Shed { retry_after: None },
        }
    }

    /// The handling an entity hold or a domain pause takes from a mode the ingestor honors.
    fn declared_by(active: &IngestQuiesceMode) -> Self {
        match active {
            IngestQuiesceMode::Suspend => Self::Suspend,
            IngestQuiesceMode::Drop => Self::Drop,
            IngestQuiesceMode::Reject { retry_after } => Self::Reject {
                retry_after: quiesce_retry_after(retry_after),
            },
            IngestQuiesceMode::Buffer { max_size, overflow } => Self::Buffer {
                max_size: quiesce_max_size_bytes(max_size),
                overflow: *overflow,
            },
            IngestQuiesceMode::EndpointBuffer { max_size, response } => Self::EndpointBuffer {
                max_size: quiesce_max_size_bytes(max_size),
                response: *response,
            },
        }
    }

    fn suspends_intake(self) -> bool {
        match self {
            Self::Suspend | Self::SuspendAndShed => true,
            Self::Shed { .. }
            | Self::Drop
            | Self::Reject { .. }
            | Self::Buffer { .. }
            | Self::EndpointBuffer { .. } => false,
        }
    }

    fn skips_poll(self) -> bool {
        match self {
            Self::Suspend | Self::SuspendAndShed | Self::Shed { .. } => true,
            Self::Drop
            | Self::Reject { .. }
            | Self::Buffer { .. }
            | Self::EndpointBuffer { .. } => false,
        }
    }

    /// The delay a rejected payload or admission tells its sender to wait before retrying.
    fn retry_after(self) -> Option<Duration> {
        match self {
            Self::Shed { retry_after } | Self::Reject { retry_after } => retry_after,
            Self::Suspend
            | Self::SuspendAndShed
            | Self::Drop
            | Self::Buffer { .. }
            | Self::EndpointBuffer { .. } => None,
        }
    }
}

/// What intake does under one publication of an ingestor's quiesce reasons and modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor task checks its retained quiesce state before each admitted \
                  payload or poll"
    )
)]
enum IngestorQuiesceDecision {
    /// No reason is engaged: ingestors poll, endpoints admit and every payload dispatches.
    Open,
    Quiesced {
        /// The engaged reason that takes precedence, which `DESCRIBE INGESTOR` reports.
        cause: IngestorQuiesceCause,
        handling: IngestorQuiesceHandling,
    },
}

impl IngestorQuiesceDecision {
    fn new(reasons: IngestorQuiesceReasons, modes: &IngestorQuiesceModes) -> Self {
        let Some(cause) = reasons.active() else {
            return Self::Open;
        };
        let handling = IngestorQuiesceHandling::new(cause, modes);
        Self::Quiesced { cause, handling }
    }

    fn cause(self) -> Option<IngestorQuiesceCause> {
        match self {
            Self::Open => None,
            Self::Quiesced { cause, .. } => Some(cause),
        }
    }

    fn suspends_intake(self) -> bool {
        match self {
            Self::Open => false,
            Self::Quiesced { handling, .. } => handling.suspends_intake(),
        }
    }

    fn skips_poll(self) -> bool {
        match self {
            Self::Open => false,
            Self::Quiesced { handling, .. } => handling.skips_poll(),
        }
    }

    /// Whether retained pause-buffer payloads may replay into the graph under this decision.
    ///
    /// A departing unit drains while the graph's relays are still open, so it replays any earlier
    /// pause-buffered records in order ahead of broker-drained messages before leaving the broker.
    fn allows_replay(self) -> bool {
        matches!(
            self,
            Self::Open
                | Self::Quiesced {
                    cause: IngestorQuiesceCause::DepartingUnit,
                    ..
                }
        )
    }
}

/// One ingestor's quiesce reasons and modes, with the decision they produce.
///
/// Every engagement, release and declared-mode change publishes a replacement whole, so a reader
/// never sees reasons, modes and a decision that came from different changes.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor task checks its retained quiesce state before each admitted \
                  payload or poll"
    )
)]
struct IngestorQuiescePublication {
    reasons: IngestorQuiesceReasons,
    modes: IngestorQuiesceModes,
    /// Derived from `reasons` and `modes` when the publication is built. Every message, poll and
    /// endpoint admission reads it; deriving it there instead would resolve the engaged cause and
    /// parse the mode's retry delay and size bound once per message.
    decision: IngestorQuiesceDecision,
}

impl IngestorQuiescePublication {
    fn new(reasons: IngestorQuiesceReasons, modes: IngestorQuiesceModes) -> Self {
        let decision = IngestorQuiesceDecision::new(reasons, &modes);
        Self {
            reasons,
            modes,
            decision,
        }
    }

    fn engaging(&self, cause: IngestorQuiesceCause) -> Self {
        let mut reasons = self.reasons;
        reasons.engage(cause);
        Self::new(reasons, self.modes.clone())
    }

    /// Releasing the last engaged reason makes a mode declared during the hold active.
    fn releasing(&self, cause: IngestorQuiesceCause) -> (Self, bool) {
        let mut reasons = self.reasons;
        let released = reasons.release(cause);
        let mut modes = self.modes.clone();
        if reasons.active().is_none() {
            if let Some(pending) = modes.pending.take() {
                modes.active = pending;
            }
            modes.active_supported_by_connector = true;
        }
        (Self::new(reasons, modes), released)
    }

    /// While a reason is engaged, the mode in effect when the hold began keeps governing it and
    /// `declared` waits for the release.
    fn declaring(&self, declared: &IngestQuiesceMode, active_supported_by_connector: bool) -> Self {
        let mut modes = self.modes.clone();
        if self.reasons.active().is_some() {
            modes.active_supported_by_connector = active_supported_by_connector;
            modes.pending = Some(declared.clone());
        } else {
            modes.active = declared.clone();
            modes.pending = None;
            modes.active_supported_by_connector = true;
        }
        Self::new(self.reasons, modes)
    }
}

/// One buffered message's ingest metadata, owned.
///
/// A quiesced ingestor replays its payloads after the ingestor messages are gone, so the
/// buffer owns these values and appends them into the group's builders on replay. It keeps the
/// value of every field the message's entity declares, whichever of them the ingestor's programs
/// read, so a replayed message builds the same columns a delivered one would.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct BufferedIngestMetadata {
    fields: RetainedIngestMetadata,
    headers: BufferedIngestHeaders,
    position: Option<TransportPosition>,
}

/// How a buffered message keeps its transport headers.
#[derive(Debug, Clone)]
enum BufferedIngestHeaders {
    /// A copy taken when the message was buffered.
    Copied(RetainedIngestHeaders),
    /// The exact snapshot the message shared with the rest of its connection, kept by reference
    /// rather than copied per message.
    Shared(Arc<RetainedIngestHeaders>),
}

impl BufferedIngestMetadata {
    /// Takes what `row` lends, so the buffer keeps it after the ingestor message is gone.
    pub(in crate::runtime) fn retain(row: &IngestMetadataRow<'_>) -> Self {
        let headers = match row.headers {
            IngestRowHeaders::Borrowed(headers) => {
                BufferedIngestHeaders::Copied(RetainedIngestHeaders::capture(headers))
            }
            IngestRowHeaders::Shared(headers) => BufferedIngestHeaders::Shared(headers.clone()),
        };
        Self {
            fields: RetainedIngestMetadata::capture(row.fields),
            headers,
            position: row.position.map(TransportPosition::retain),
        }
    }

    /// The metadata of a message a paced ingestor returned owned: the values of the fields its
    /// entity declares, and its headers. A paced transport names no position.
    pub(in crate::runtime) fn polled(
        fields: RetainedIngestMetadata,
        headers: RetainedIngestHeaders,
    ) -> Self {
        Self {
            fields,
            headers: BufferedIngestHeaders::Copied(headers),
            position: None,
        }
    }

    /// The metadata of a buffered message whose ingestor declares no metadata field and carries no
    /// transport headers.
    #[cfg(test)]
    pub(in crate::runtime) fn without_headers() -> Self {
        Self {
            fields: RetainedIngestMetadata::none(0),
            headers: BufferedIngestHeaders::Copied(RetainedIngestHeaders::none()),
            position: None,
        }
    }

    pub(super) fn row(&self) -> IngestMetadataRow<'_> {
        let headers = match &self.headers {
            BufferedIngestHeaders::Copied(headers) => IngestRowHeaders::Borrowed(headers),
            BufferedIngestHeaders::Shared(headers) => IngestRowHeaders::Shared(headers),
        };
        IngestMetadataRow {
            fields: &self.fields,
            headers,
            position: self.position.as_ref().map(TransportPosition::borrowed),
        }
    }
}

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor task checks its retained quiesce state before each admitted \
                  payload or poll"
    )
)]
pub(in crate::runtime) struct BufferedIngestPayload {
    /// The payloads' bytes, which a delivery decoding them shares rather than copies.
    pub(super) payloads: Vec<Bytes>,
    /// Row-aligned with `payloads`.
    pub(super) metadata: Vec<BufferedIngestMetadata>,
    observed_at: Timestamp,
    /// The bytes' count in the node's line for ingest, kept since their ingestor read them whole.
    /// It goes wherever the bytes go, and the pause buffer that retains them takes it over.
    count: Option<nervix_execution::HeldBytes>,
}

impl BufferedIngestPayload {
    pub(in crate::runtime) fn new(
        payload: &[u8],
        metadata: BufferedIngestMetadata,
        observed_at: Timestamp,
    ) -> Self {
        Self {
            payloads: vec![Bytes::copy_from_slice(payload)],
            metadata: vec![metadata],
            observed_at,
            count: None,
        }
    }

    pub(in crate::runtime) fn batch(
        entries: Vec<(Vec<u8>, BufferedIngestMetadata)>,
        observed_at: Timestamp,
    ) -> Self {
        let mut payloads = Vec::with_capacity(entries.len());
        let mut metadata = Vec::with_capacity(entries.len());
        for (payload, entry) in entries {
            payloads.push(Bytes::from(payload));
            metadata.push(entry);
        }
        Self {
            payloads,
            metadata,
            observed_at,
            count: None,
        }
    }

    /// The first payload this buffer holds.
    #[cfg(test)]
    pub(in crate::runtime) fn payload(&self) -> &[u8] {
        self.payloads.first().verified(
            "both constructors take at least one payload with its metadata, and the batching \
             caller skips an empty set",
        )
    }

    /// The payloads this buffer holds, in order, for a delivery that decodes them: the payload at
    /// a place in the buffer has its metadata at the same place in [`Self::metadata_rows`]. Each
    /// shares this buffer's bytes, so the delivery outlives whatever holds the buffer.
    pub(super) fn kept_payloads(&self) -> impl Iterator<Item = BatchPayload<'static>> + '_ {
        self.payloads
            .iter()
            .map(|payload| BatchPayload::Kept(payload.clone()))
    }

    /// The metadata row of every payload this buffer holds, in order.
    pub(super) fn metadata_rows(&self) -> Vec<IngestMetadataRow<'_>> {
        self.metadata
            .iter()
            .map(BufferedIngestMetadata::row)
            .collect()
    }

    pub(super) const fn observed_at(&self) -> Timestamp {
        self.observed_at
    }

    pub(super) fn byte_len(&self) -> usize {
        self.payloads.iter().map(Bytes::len).sum()
    }
}

#[derive(Debug)]
pub(in crate::runtime) enum IngestorQuiesceIntake {
    Dispatch(BufferedIngestPayload),
    Buffered,
    Dropped,
    Rejected,
}

#[path = "ingestor_quiesce_arriving.rs"]
mod arriving;

#[path = "ingestor_quiesce_replacement.rs"]
mod replacement;
pub(in crate::runtime) use arriving::ArrivingQuiesceIntake;

#[path = "ingestor_quiesce_endpoint.rs"]
mod endpoint_decision;
pub(super) use endpoint_decision::EndpointPauseIntake;

#[path = "ingestor_quiesce_reads.rs"]
mod reads;
pub(in crate::runtime) use reads::{IngestorActiveSubscription, IngestorLoopRead};

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "ingestor instance and retained payload",
        bound = "configured MAX SIZE per ingestor instance, counting a payload out for delivery; \
                 replay and termination fences; no guard across an await",
        reason = "the ingestor retains its quiescence control for the exact intake lifetime"
    )
)]
pub(in crate::runtime) struct IngestorQuiesceControl {
    /// Loaded without a lock by every message, poll and admission. Every change replaces it
    /// through `rcu`, deriving the replacement from the publication it replaces, so concurrent
    /// changes never overwrite one another.
    published: ArcSwap<IngestorQuiescePublication>,
    /// The reads the ingestor's loops have underway. Each loop counts its read before it looks at
    /// the published decision, and whoever publishes one looks at the count afterwards.
    reads: DrainCount,
    /// Active broker subscriptions held by the ingestor's loops. Only a departing-unit drain waits
    /// on this count so an unsubscribe-and-drain finishes before surviving instances pause; normal
    /// stops, shutdowns, and handoffs wait only on `reads`.
    subscriptions: DrainCount,
    /// Intake reaches the retained payloads only under a buffering decision, and replay only while
    /// `buffered_records` counts some.
    buffer: nervix_primitives::sync::blocking::Mutex<IngestorQuiesceBuffer>,
    pub(super) listener_replacement: super::ingestors::connector::BrokerListenerReplacement,
    pub(super) changed: Notify,
    /// Changes only while `buffer` is locked, so whenever that lock is free it counts exactly the
    /// payloads retained.
    pub(super) buffered_records: AtomicUsize,
    pub(super) buffered_bytes: AtomicUsize,
    pub(super) dropped_total: AtomicU64,
    pub(super) rejected_total: AtomicU64,
    pub(super) metrics: RuntimeMetrics,
    pub(super) metric_labels: IngestorQuiesceMetrics,
}

/// The exact publication an ingestor host last observed before it awaited dispatch or a new batch.
/// Keeping the Arc alive also prevents a later publication from reusing its address.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct IngestorQuiesceObservation {
    publication: StdArc<IngestorQuiescePublication>,
}

impl IngestorQuiesceObservation {
    /// Whether the observed publication quiesces the ingestor.
    pub(in crate::runtime) fn is_quiesced(&self) -> bool {
        self.publication.decision.cause().is_some()
    }

    /// Whether retained pause-buffer payloads may replay under this observation.
    pub(in crate::runtime) fn allows_replay(&self) -> bool {
        self.publication.decision.allows_replay()
    }
}

/// How the wait of a live payload on its way to its ingest group ended.
#[derive(Debug)]
pub(in crate::runtime) enum LiveDeliveryEnd<T> {
    /// The delivery completed with its output.
    Completed(T),
    /// The ingestor stopped first.
    Stopped,
    /// A quiesce publication newer than the decision the payload was taken in under arrived first,
    /// so the payload is decided again.
    Redecide,
}

impl IngestorQuiesceControl {
    /// A control whose pause buffer reports to no node's held memory, for a test.
    #[cfg(test)]
    pub(super) fn new(
        mode: IngestQuiesceMode,
        metrics: RuntimeMetrics,
        metric_labels: IngestorQuiesceMetrics,
    ) -> Self {
        Self::held(mode, metrics, metric_labels, None)
    }

    /// A control whose pause buffer shows what it retains in `held`, the node's line for ingest:
    /// payloads the ingestor holds before decoding.
    pub(super) fn held(
        mode: IngestQuiesceMode,
        metrics: RuntimeMetrics,
        metric_labels: IngestorQuiesceMetrics,
        held: Option<&nervix_execution::HeldLine>,
    ) -> Self {
        let endpoint = matches!(
            mode,
            IngestQuiesceMode::EndpointBuffer { .. } | IngestQuiesceMode::Reject { .. }
        );
        let modes = IngestorQuiesceModes {
            active: mode,
            pending: None,
            active_supported_by_connector: true,
        };
        let publication = IngestorQuiescePublication::new(IngestorQuiesceReasons::default(), modes);
        let mut buffer = IngestorQuiesceBuffer::new(endpoint);
        if let Some(held) = held {
            buffer.held_in(held);
        }
        Self {
            published: ArcSwap::from_pointee(publication),
            reads: DrainCount::default(),
            subscriptions: DrainCount::default(),
            buffer: nervix_primitives::sync::blocking::Mutex::new(buffer),
            listener_replacement: Default::default(),
            changed: Notify::new(),
            buffered_records: AtomicUsize::new(0),
            buffered_bytes: AtomicUsize::new(0),
            dropped_total: AtomicU64::new(0),
            rejected_total: AtomicU64::new(0),
            metrics,
            metric_labels,
        }
    }

    /// The entity whose payloads this quiesce keeps, which its metric series name.
    pub(super) fn entity(&self) -> nervix_models::IngestorEntityKind {
        self.metric_labels.entity()
    }

    /// Whether this is the quiesce of an ingestor that reads `entity`. No other one can deliver what
    /// it keeps.
    fn belongs_to(&self, entity: nervix_models::IngestorEntityKind) -> bool {
        self.entity() == entity
    }

    pub(super) fn endpoint_request_policy(
        &self,
        plan: &EndpointRequestPlan,
    ) -> EndpointRequestPolicy {
        let mut buffer = self.buffer.lock();
        EndpointRequestPolicy::new(plan, &buffer.endpoint().capacity)
    }

    pub(super) fn sync_buffered_metrics(&self) {
        self.metrics.set_ingestor_quiesce_buffered(
            &self.metric_labels,
            self.buffered_records.load(Ordering::Relaxed),
            self.buffered_bytes.load(Ordering::Relaxed),
        );
    }

    pub(super) fn record_dropped(&self, count: u64) {
        self.dropped_total.fetch_add(count, Ordering::Relaxed);
        self.metrics
            .increment_ingestor_quiesce_dropped(&self.metric_labels, count);
    }

    pub(super) fn record_rejected(&self, count: u64) {
        self.rejected_total.fetch_add(count, Ordering::Relaxed);
        self.metrics
            .increment_ingestor_quiesce_rejected(&self.metric_labels, count);
    }

    pub(super) fn update_declared_mode(
        &self,
        declared: &IngestQuiesceMode,
        active_supported_by_connector: bool,
    ) {
        self.published
            .rcu(|current| current.declaring(declared, active_supported_by_connector));
        self.changed.notify_waiters();
    }

    pub(super) fn engage(&self, cause: IngestorQuiesceCause) {
        self.published.rcu(|current| current.engaging(cause));
        self.changed.notify_waiters();
    }

    /// Releases `cause` and reports whether that reason was held in the publication it replaced.
    pub(super) fn release(&self, cause: IngestorQuiesceCause) -> bool {
        let mut released = false;
        self.published.rcu(|current| {
            let (next, was_held) = current.releasing(cause);
            // If the publication races another update, `rcu` runs this closure again. The
            // result belongs to the update that actually publishes.
            released = was_held;
            next
        });
        self.changed.notify_waiters();
        released
    }

    fn decision(&self) -> IngestorQuiesceDecision {
        self.published.load().decision
    }

    pub(in crate::runtime) fn cause(&self) -> Option<IngestorQuiesceCause> {
        self.decision().cause()
    }

    pub(in crate::runtime) fn is_quiesced(&self) -> bool {
        self.cause().is_some()
    }

    pub(in crate::runtime) fn allows_replay(&self) -> bool {
        self.decision().allows_replay()
    }

    /// Whether memory pressure is among the reasons engaged, whichever reason takes precedence.
    fn paused_by_memory_pressure(&self) -> bool {
        self.published.load().reasons.memory_pressure
    }

    fn mode(&self) -> IngestQuiesceMode {
        self.published.load().modes.active.clone()
    }

    pub(in crate::runtime) fn should_suspend_intake(&self) -> bool {
        self.decision().suspends_intake()
    }

    pub(in crate::runtime) fn should_skip_poll(&self) -> bool {
        self.decision().skips_poll()
    }

    pub(in crate::runtime) fn observation(&self) -> IngestorQuiesceObservation {
        IngestorQuiesceObservation {
            publication: self.published.load_full(),
        }
    }

    pub(in crate::runtime) async fn wait_until_not_suspended(&self) {
        let mut observation = self.observation();
        loop {
            nervix_primitives::task::consume_budget().await;
            if !observation.publication.decision.suspends_intake()
                || (observation.publication.decision.allows_replay() && self.retains_payloads())
            {
                return;
            }
            self.wait_for_change_since(&mut observation).await;
        }
    }

    /// Waits for a publication newer than the decision an ingestor host already acted on.
    ///
    /// `notify_waiters` does not retain a permit. Register before comparing publications so a
    /// change between that decision and this wait is observed immediately, including one that
    /// lands while the host is awaiting dispatch.
    pub(in crate::runtime) async fn wait_for_change_since(
        &self,
        observation: &mut IngestorQuiesceObservation,
    ) {
        let changed = self.changed.notified();
        let mut changed = std::pin::pin!(changed);
        changed.as_mut().enable();
        let current = self.published.load_full();
        if !StdArc::ptr_eq(&observation.publication, &current) {
            observation.publication = current;
            return;
        }
        changed.await;
        observation.publication = self.published.load_full();
    }

    /// What becomes of `payload` under the decision in effect now.
    #[cfg(test)]
    pub(in crate::runtime) fn intake(
        &self,
        payload: BufferedIngestPayload,
        endpoint: bool,
    ) -> IngestorQuiesceIntake {
        self.intake_under(&self.observation(), payload, endpoint)
    }

    /// What becomes of `payload` under `decided`, the decision its host takes it in under. The host
    /// observed it once nothing retained could still go ahead of the payload.
    pub(in crate::runtime) fn intake_under(
        &self,
        decided: &IngestorQuiesceObservation,
        payload: BufferedIngestPayload,
        endpoint: bool,
    ) -> IngestorQuiesceIntake {
        let IngestorQuiesceDecision::Quiesced { handling, .. } = decided.publication.decision
        else {
            return IngestorQuiesceIntake::Dispatch(payload);
        };
        match handling {
            IngestorQuiesceHandling::Suspend => {
                // Never let a payload already in hand jump ahead of records an earlier pause still
                // retains while replay is paused.
                if self.retains_payloads() {
                    return match IngestorQuiesceHandling::declared_by(
                        &decided.publication.modes.active,
                    ) {
                        IngestorQuiesceHandling::Buffer { max_size, overflow } => {
                            self.retain(payload, max_size, RetentionOverflow::Declared(overflow))
                        }
                        IngestorQuiesceHandling::EndpointBuffer { max_size, .. } => {
                            self.retain(payload, max_size, RetentionOverflow::Reject)
                        }
                        _ => {
                            if endpoint {
                                self.record_rejected(1);
                                IngestorQuiesceIntake::Rejected
                            } else {
                                self.record_dropped(1);
                                IngestorQuiesceIntake::Dropped
                            }
                        }
                    };
                }
                IngestorQuiesceIntake::Dispatch(payload)
            }
            IngestorQuiesceHandling::SuspendAndShed | IngestorQuiesceHandling::Shed { .. } => {
                if endpoint {
                    self.record_rejected(1);
                    return IngestorQuiesceIntake::Rejected;
                }
                self.record_dropped(1);
                IngestorQuiesceIntake::Dropped
            }
            IngestorQuiesceHandling::Drop => {
                self.record_dropped(1);
                IngestorQuiesceIntake::Dropped
            }
            IngestorQuiesceHandling::Reject { .. } => {
                self.record_rejected(1);
                IngestorQuiesceIntake::Rejected
            }
            IngestorQuiesceHandling::EndpointBuffer { max_size, .. } => {
                self.retain(payload, max_size, RetentionOverflow::Reject)
            }
            IngestorQuiesceHandling::Buffer { max_size, overflow } => {
                self.retain(payload, max_size, RetentionOverflow::Declared(overflow))
            }
        }
    }

    /// Takes over `payload`, which a copy of this unit has in hand as it stops, as an entity hold
    /// would: a mode that buffers retains it for the next copy, behind everything retained before
    /// it, within its `MAX SIZE` and by its `ON OVERFLOW`. Under any other mode, or while a reason
    /// that outranks the hold is engaged and buffers nothing, the payload goes back to its host.
    pub(in crate::runtime) fn retain_for_next_copy(
        &self,
        payload: BufferedIngestPayload,
    ) -> IngestorQuiesceIntake {
        let held = {
            self.published
                .load()
                .engaging(IngestorQuiesceCause::EntityHold)
        };
        match held.decision {
            IngestorQuiesceDecision::Quiesced {
                handling: IngestorQuiesceHandling::Buffer { max_size, overflow },
                ..
            } => self.retain(payload, max_size, RetentionOverflow::Declared(overflow)),
            IngestorQuiesceDecision::Quiesced { .. } | IngestorQuiesceDecision::Open => {
                IngestorQuiesceIntake::Dispatch(payload)
            }
        }
    }

    /// Retains `payload` for this unit within `max_size` bytes, applying `overflow` when it does
    /// not fit.
    ///
    /// A payload out for delivery keeps its bytes and cannot be evicted, so when evicting every
    /// other retained payload would still leave no room, the new payload is the one discarded.
    fn retain(
        &self,
        payload: BufferedIngestPayload,
        max_size: usize,
        overflow: RetentionOverflow,
    ) -> IngestorQuiesceIntake {
        let payload_bytes = payload.byte_len();
        let mut buffer = self.buffer.lock();
        if buffer.terminated() {
            return IngestorQuiesceIntake::Dropped;
        }
        let fits = buffer.charge(payload_bytes) <= buffer.remaining_capacity(max_size);
        match overflow {
            RetentionOverflow::Reject => {
                if !fits {
                    self.record_rejected(1);
                    return IngestorQuiesceIntake::Rejected;
                }
                buffer.endpoint().max_size = Some(max_size);
            }
            RetentionOverflow::Declared(IngestQuiesceOverflow::DropNewest) => {
                if !fits {
                    self.record_dropped(1);
                    return IngestorQuiesceIntake::Dropped;
                }
            }
            RetentionOverflow::Declared(IngestQuiesceOverflow::DropOldest) => {
                if !buffer.fits_after_eviction(payload_bytes, max_size) {
                    self.record_dropped(1);
                    return IngestorQuiesceIntake::Dropped;
                }
                while payload_bytes > buffer.remaining_capacity(max_size) {
                    let dropped = buffer.pop_first().verified(
                        "the capacity check above leaves room once every evictable payload is gone",
                    );
                    let bytes = dropped.payload().byte_len();
                    buffer.release(bytes);
                    self.buffered_records.fetch_sub(1, Ordering::SeqCst);
                    self.buffered_bytes.fetch_sub(bytes, Ordering::Relaxed);
                    self.record_dropped(1);
                }
            }
        }
        buffer.admit(payload, payload_bytes);
        self.count_retained(payload_bytes);
        IngestorQuiesceIntake::Buffered
    }

    fn count_retained(&self, bytes: usize) {
        self.buffered_records.fetch_add(1, Ordering::SeqCst);
        self.buffered_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.sync_buffered_metrics();
    }

    fn count_released(&self, bytes: usize) {
        self.buffered_records.fetch_sub(1, Ordering::SeqCst);
        self.buffered_bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.sync_buffered_metrics();
    }

    /// Waits as [`Self::wait_for_change_since`] does, and also returns once the ingestor can take a
    /// retained payload out for delivery. A stand-in of the ingestor keeps a request for it while
    /// this quiesce is open, which can land after the ingestor's last look found nothing to
    /// deliver: the wait registers for the notification that retention sends before it looks at
    /// the buffer, so that notification is never missed.
    pub(in crate::runtime) async fn wait_for_change_or_delivery(
        &self,
        observation: &mut IngestorQuiesceObservation,
    ) {
        let changed = self.changed.notified();
        let mut changed = std::pin::pin!(changed);
        changed.as_mut().enable();
        let current = self.published.load_full();
        if !StdArc::ptr_eq(&observation.publication, &current) {
            observation.publication = current;
            return;
        }
        if current.decision.allows_replay()
            && self.retains_payloads()
            && self.buffer.lock().can_take()
        {
            return;
        }
        changed.await;
        observation.publication = self.published.load_full();
    }

    /// Waits until this ingestor is quiesced, which a delivery of a retained payload must not
    /// outlast.
    #[allow(dead_code)]
    pub(in crate::runtime) async fn wait_until_quiesced(&self) {
        let mut observation = self.observation();
        loop {
            nervix_primitives::task::consume_budget().await;
            if observation.publication.decision.cause().is_some() {
                return;
            }
            self.wait_for_change_since(&mut observation).await;
        }
    }

    /// Waits until retained payloads may no longer replay into the graph.
    pub(in crate::runtime) async fn wait_until_replay_stops(&self) {
        let mut observation = self.observation();
        loop {
            nervix_primitives::task::consume_budget().await;
            if !observation.publication.decision.allows_replay() {
                return;
            }
            self.wait_for_change_since(&mut observation).await;
        }
    }

    /// How a suspending broker ingestor should leave its subscription under the active cause.
    pub(in crate::runtime) fn suspend_drain_mode(&self) -> nervix_connector::IngestorSuspendDrain {
        match self.cause() {
            Some(IngestorQuiesceCause::DepartingUnit) => {
                nervix_connector::IngestorSuspendDrain::LeaveSubscription
            }
            _ => nervix_connector::IngestorSuspendDrain::PreservePersistentSession,
        }
    }

    /// Held endpoint responses end when intake stops for shutdown or ownership handoff. A
    /// resumable pause still lets an admitted request finish through its existing ACK root, and so
    /// does a domain's stop: its admitted message finishes before the stop ends, or the stop's
    /// teardown ends the request's intake lifetime.
    pub(in crate::runtime) async fn wait_until_intake_stops(&self) {
        let mut observation = self.observation();
        loop {
            nervix_primitives::task::consume_budget().await;
            if observation
                .publication
                .decision
                .cause()
                .is_some_and(|cause| {
                    matches!(
                        cause,
                        IngestorQuiesceCause::Shutdown | IngestorQuiesceCause::OwnershipHandoff
                    )
                })
            {
                return;
            }
            self.wait_for_change_since(&mut observation).await;
        }
    }

    /// Runs `delivery`, the work that brings a live payload to its ingest group, until it
    /// completes, `stop` turns true, or a publication newer than `decided` replaces the decision
    /// the payload was taken in under. A new decision leaves `decided` observing it, and ends
    /// `delivery` wherever it waits so that the payload can be decided again.
    ///
    /// `stop` is a receiver the caller keeps for this race alone: the wait marks the stop as seen
    /// on it.
    pub(in crate::runtime) async fn run_until_redecided<T>(
        &self,
        decided: &mut IngestorQuiesceObservation,
        stop: &mut watch::Receiver<bool>,
        delivery: impl Future<Output = T>,
    ) -> LiveDeliveryEnd<T> {
        nervix_primitives::select! {
            biased;
            output = delivery => LiveDeliveryEnd::Completed(output),
            _ = stop.wait_for(|stop| *stop) => LiveDeliveryEnd::Stopped,
            () = self.wait_for_change_since(decided) => LiveDeliveryEnd::Redecide,
        }
    }

    /// Whether this unit retains a payload, out for delivery or not. The count changes only under
    /// the buffer's lock, so it reflects every admission that completed before this read, which
    /// takes no lock.
    pub(in crate::runtime) fn retains_payloads(&self) -> bool {
        self.buffered_records.load(Ordering::SeqCst) != 0
    }

    /// Takes the oldest payload this unit retained out for delivery, unless replay is paused or
    /// that payload is already out.
    pub(in crate::runtime) fn take_buffered(&self) -> Option<RetainedDelivery<'_>> {
        if !self.decision().allows_replay() {
            return None;
        }
        // Every ingestor asks on every loop turn, and payloads are retained only under a buffering
        // decision, so one that retains none answers without the lock.
        if !self.retains_payloads() {
            return None;
        }
        let payload = { self.buffer.lock().take_oldest()? };
        Some(RetainedDelivery {
            control: self,
            payload: Some(payload),
        })
    }

    /// Ends the delivery of the payload this unit has out, as `end` says. A payload that leaves
    /// stops being counted; one returned is counted as it was. A buffer that no longer counts the
    /// delivery, because the ingestor's termination discarded it, is left as it is.
    fn end_delivery(&self, end: DeliveryEnd) -> bool {
        let mut buffer = self.buffer.lock();
        let abandoned = match end {
            DeliveryEnd::Left => false,
            DeliveryEnd::Returned(payload)
                if !payload.reply().is_some_and(EndpointPauseReply::abandoned) =>
            {
                // Client cancellation takes the same lock to remove a waiting identity.
                // Check under it so the payload cannot return after that removal.
                buffer.return_delivery(payload);
                return false;
            }
            DeliveryEnd::Returned(_) => true,
        };
        let Some(bytes) = buffer.finish_delivery() else {
            return false;
        };
        self.count_released(bytes);
        if abandoned {
            self.record_dropped(1);
        }
        true
    }

    pub(super) fn counters(&self) -> IngestorQuiesceCounters {
        IngestorQuiesceCounters {
            buffered_records: self.buffered_records.load(Ordering::Relaxed),
            buffered_bytes: self.buffered_bytes.load(Ordering::Relaxed),
            dropped_total: self.dropped_total.load(Ordering::Relaxed),
            rejected_total: self.rejected_total.load(Ordering::Relaxed),
        }
    }
}

pub(super) fn quiesce_max_size_bytes(value: &str) -> usize {
    let Ok(size) = value.parse::<ubyte::ByteUnit>() else {
        return 0;
    };
    size.as_u64().arch_into()
}

fn quiesce_retry_after(value: &str) -> Option<Duration> {
    parse_duration_text(value).ok()
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IngestorQuiesceCounters {
    pub(crate) buffered_records: usize,
    pub(crate) buffered_bytes: usize,
    pub(crate) dropped_total: u64,
    pub(crate) rejected_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RuntimeReconnectStatus {
    pub(super) backoff: Duration,
    pub(super) retry_at: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IngestorRetryStatus {
    pub(super) reconnect: RuntimeReconnectStatus,
    pub(super) outcome: nervix_models::ConnectorOutcome,
}

impl IngestorRetryStatus {
    pub(super) fn new(backoff: Duration, outcome: nervix_models::ConnectorOutcome) -> Self {
        Self {
            reconnect: RuntimeReconnectStatus {
                backoff,
                retry_at: Instant::now() + backoff,
            },
            outcome,
        }
    }
}

/// What the concrete instances of one ingestor publish about it on this node, for its `DESCRIBE INGESTOR`.
#[derive(Debug, Default)]
pub(super) struct IngestorStatus {
    /// The connector's failure and the retry that follows it, while it has one.
    pub(super) connection: task_status::TaskStatus<IngestorRetryStatus>,
    /// The latest decode rejection of a payload the ingestor's codec refused on this node.
    last_decode_rejection: ArcSwapOption<DecodeRejection>,
    /// Resolved once by a connector that supplies a topic-partition consumer count.
    pub(super) topic_partition_consumers:
        nervix_primitives::sync::blocking::OnceLock<nervix_connector::BufferOwnerTally>,
}

impl IngestorStatus {
    /// Publishes `rejection` as the latest decode rejection, in place of the one before it.
    pub(super) fn record_decode_rejection(&self, rejection: DecodeRejection) {
        self.last_decode_rejection
            .store(Some(StdArc::new(rejection)));
    }

    pub(super) fn last_decode_rejection(&self) -> Option<StdArc<DecodeRejection>> {
        self.last_decode_rejection.load_full()
    }
}

impl Runtime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "a report reads a driver-owned buffer count")
    )]
    pub(super) fn observed_topic_partition_consumers(
        &self,
        key: &DomainNodeUnitRef,
    ) -> Option<u64> {
        let status = self.inner.ingestor_statuses.get(key)?;
        Some(status.topic_partition_consumers.get()?.sample())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit's loop host and its connector's handle each resolve the unit's \
                      status once and publish through the one they kept"
        )
    )]
    pub(super) fn ingestor_status(&self, key: &DomainNodeUnitRef) -> Arc<IngestorStatus> {
        if let Some(status) = self.inner.ingestor_statuses.get(key) {
            return status.clone();
        }
        // A unit's loop host and its connector's handle both publish through this status, and
        // either may be the first to ask, so the entry decides which one status they share.
        self.inner
            .ingestor_statuses
            .entry(key.clone())
            .or_insert_with(|| Arc::new(IngestorStatus::default()))
            .clone()
    }

    pub(in crate::runtime) fn record_ingestor_transient_error(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        error: impl Into<String>,
    ) {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        );
        self.ingestor_status(&key)
            .connection
            .record_error(error.into());
    }

    pub(in crate::runtime) fn clear_ingestor_transient_error(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        );
        if let Some(status) = self.inner.ingestor_statuses.get(&key) {
            status.connection.clear();
        }
    }

    pub(in crate::runtime) fn prepare_ingestor_readiness(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) -> IngestorInstanceReadiness {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        );
        if let Some(predecessor) = self.inner.ingestor_readiness.get(&key) {
            predecessor.retire();
        }
        let readiness = IngestorInstanceReadiness::new();
        self.inner.ingestor_readiness.insert(key, readiness.clone());
        readiness
    }

    /// The quiesce of `ingestor` on this node, which lasts as long as the ingestor is installed
    /// here, whichever of its copies runs.
    ///
    /// It belongs to one entity: what it keeps was read as that entity reads it. When a statement
    /// gave the ingestor's name to another entity, that entity starts with a quiesce of its own, and
    /// what the former one still kept is dropped with it.
    pub(in crate::runtime) fn prepare_ingestor_quiescence(
        &self,
        domain: &DomainName,
        ingestor: &IngestorSpec,
    ) -> Arc<IngestorQuiesceControl> {
        let entity = ingestor.declared_input.entity_kind();
        if let Some(control) = self.ingestor_quiesce_control(domain, &ingestor.name, ingestor.unit)
        {
            if control.belongs_to(entity) {
                let active_supported_by_connector =
                    ingestor.declared_input.supports_quiesce(&control.mode());
                control.update_declared_mode(
                    ingestor.declared_input.quiesce_mode(),
                    active_supported_by_connector,
                );
                return control;
            }
            // Start already joined any listener that belonged to the old input.
            drop(self.remove_ingestor_quiescence(
                domain,
                &ingestor.name,
                ingestor.unit,
                IngestorQuiesceEnd::InputRetired,
            ));
        }
        let key = ingestor.runtime_key();
        let dispatcher = self.inner.remote_dispatcher.load();
        let metric_labels = self.inner.metrics.register_ingestor_quiesce(
            domain,
            &ingestor.name,
            ingestor.unit,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            entity,
        );
        // What the ingestor retains while it is paused is a payload held before decoding.
        let control = Arc::new(IngestorQuiesceControl::held(
            ingestor.declared_input.quiesce_mode().clone(),
            self.inner.metrics.clone(),
            metric_labels,
            Some(
                &self
                    .unit_memory(&key)
                    .line(nervix_models::HeldMemoryHolder::Ingest),
            ),
        ));
        self.inner.ingestor_quiescence.insert(key, control.clone());
        // Read after the control is visible, and under the lock a pause marks itself under, so a
        // memory-pressure pause either engages this control or is observed here.
        self.inner.memory_pressure.engage_if_paused(&control);
        // Read after the control is visible, so a local intake boundary closing concurrently
        // either engages this control itself or is observed here.
        if self.local_intake_is_closed() {
            control.engage(IngestorQuiesceCause::Shutdown);
        }
        control
    }

    pub(in crate::runtime) fn ingestor_quiesce_control(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) -> Option<Arc<IngestorQuiesceControl>> {
        self.inner
            .ingestor_quiescence
            .get(&DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
                unit,
            ))
            .map(|control| control.clone())
    }

    /// Engages one quiesce reason and returns the control it was engaged on, so the caller can
    /// release that same control rather than whichever one the ingestor holds later.
    pub(super) fn engage_ingestor_quiesce(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        cause: IngestorQuiesceCause,
    ) -> Option<Arc<IngestorQuiesceControl>> {
        let control = self.ingestor_quiesce_control(domain, ingestor, unit)?;
        control.engage(cause);
        info!(
            domain = domain.as_str(),
            ingestor = ingestor.as_str(),
            cause = cause.as_str(),
            "ingestor entered quiesce"
        );
        Some(control)
    }

    pub(super) fn release_ingestor_quiesce(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        cause: IngestorQuiesceCause,
    ) -> bool {
        let Some(control) = self.ingestor_quiesce_control(domain, ingestor, unit) else {
            return false;
        };
        if !control.release(cause) {
            return false;
        }
        info!(
            domain = domain.as_str(),
            ingestor = ingestor.as_str(),
            cause = cause.as_str(),
            "ingestor left quiesce"
        );
        true
    }

    /// The units of `domain`'s ingestors that have a quiesce on this node, whether or not a copy of
    /// them runs now.
    pub(super) fn quiescent_ingestor_units(&self, domain: &DomainName) -> Vec<DomainNodeUnitRef> {
        self.inner
            .ingestor_quiescence
            .iter()
            .filter(|entry| &entry.key().entity.domain == domain)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>()
    }

    /// Stops the intake of every ingestor of a stopping `domain`, whatever its `ON QUIESCE` mode.
    pub(super) fn engage_domain_stop_intake(&self, domain: &DomainName) {
        for ingestor in self.quiescent_ingestor_units(domain) {
            self.engage_ingestor_quiesce(
                domain,
                &IngestorName::from(ingestor.entity.identifier()),
                ingestor.unit,
                IngestorQuiesceCause::DomainStop,
            );
        }
    }

    /// Resumes the intake a called-off stop of `domain` stopped.
    pub(super) fn release_domain_stop_intake(&self, domain: &DomainName) {
        for ingestor in self.quiescent_ingestor_units(domain) {
            self.release_ingestor_quiesce(
                domain,
                &IngestorName::from(ingestor.entity.identifier()),
                ingestor.unit,
                IngestorQuiesceCause::DomainStop,
            );
        }
    }

    pub(super) fn engage_domain_ingestor_quiesce(&self, domain: &DomainName) {
        for ingestor in self.quiescent_ingestor_units(domain) {
            self.engage_ingestor_quiesce(
                domain,
                &IngestorName::from(ingestor.entity.identifier()),
                ingestor.unit,
                IngestorQuiesceCause::DomainPause,
            );
        }
    }

    pub(super) fn release_domain_ingestor_quiesce(&self, domain: &DomainName) {
        for ingestor in self.quiescent_ingestor_units(domain) {
            self.release_ingestor_quiesce(
                domain,
                &IngestorName::from(ingestor.entity.identifier()),
                ingestor.unit,
                IngestorQuiesceCause::DomainPause,
            );
        }
    }

    /// Ends the quiesce of one ingestor unit for good, as `end` says, with the seats an endpoint's
    /// ingestor has on its routes: nothing keeps a payload or a request for a next copy any more.
    /// What the quiesce still kept is lost with it, which the node reports.
    pub(super) fn remove_ingestor_quiescence(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        end: IngestorQuiesceEnd,
    ) -> impl Future<Output = ()> + use<> {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        );
        let close = if let Some((_, control)) = self.inner.ingestor_quiescence.remove(&key) {
            if control.listener_replacement.retains_listener() {
                self.inner.ingestor_statuses.remove(&key);
            }
            let (discarded, close) = control.terminate_and_take_listener(end);
            if discarded > 0 {
                warn!(
                    domain = domain.as_str(),
                    ingestor = ingestor.as_str(),
                    unit = ?unit,
                    payloads = discarded,
                    "an ended ingestor unit discarded the payloads its pause buffer retained"
                );
            }
            Some(close)
        } else {
            None
        };
        self.inner.endpoint_intake_routes.retire(&key.entity);
        async move {
            if let Some(close) = close {
                close.await;
            }
        }
    }

    pub(super) async fn clear_domain_ingestor_quiescence(&self, domain: &DomainName) {
        for ingestor in self.quiescent_ingestor_units(domain) {
            self.remove_ingestor_quiescence(
                domain,
                &IngestorName::from(ingestor.entity.identifier()),
                ingestor.unit,
                IngestorQuiesceEnd::Stopped,
            )
            .await;
        }
    }

    pub(in crate::runtime) fn clear_ingestor_readiness(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        );
        if let Some(readiness) = self.inner.ingestor_readiness.get(&key) {
            readiness.retire();
        }
        self.inner.ingestor_readiness.remove(&key);
    }

    pub(super) fn ingestor_ready(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) -> bool {
        self.inner
            .ingestor_readiness
            .get(&DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
                unit,
            ))
            .is_none_or(|readiness| readiness.is_ready())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor task checks its retained quiesce state before each admitted \
                      payload or poll"
        )
    )]
    pub(in crate::runtime) async fn wait_if_ingestor_faulted(
        &self,
        status: &task_status::TaskStatus<IngestorRetryStatus>,
        ingestor: &IngestorName,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        let Some(recheck) = self.inner.fault_injection.failed_ingestor_recheck(ingestor) else {
            return false;
        };
        status.fail(
            "ingestor fault injector failed intake".into(),
            Some(IngestorRetryStatus::new(
                recheck,
                nervix_models::ConnectorOutcome::Transient,
            )),
        );
        nervix_primitives::select! {
            changed = shutdown_rx.changed() => changed.is_err() || *shutdown_rx.borrow(),
            _ = nervix_primitives::declare_timer!(pacing, "The injected intake failure supplies the delay before intake is attempted again", sleep(recheck)) => false,
        }
    }

    /// Pauses every ingestor this node registered, including those still starting, which register
    /// their quiesce control before they run. Returns how many it paused.
    pub(crate) async fn pause_ingestors_for_memory_pressure(&self) -> usize {
        let registered = self
            .inner
            .memory_pressure
            .pause(&self.inner.ingestor_quiescence);
        let mut quiesced = 0_usize;
        for RegisteredQuiesceControl { key, control } in registered {
            nervix_primitives::task::consume_budget().await;
            control.engage(IngestorQuiesceCause::MemoryPressure);
            info!(
                domain = key.entity.domain.as_str(),
                ingestor = key.entity.identifier().as_str(),
                cause = IngestorQuiesceCause::MemoryPressure.as_str(),
                "ingestor entered quiesce"
            );
            quiesced = quiesced
                .checked_add(1)
                .assured("a node holds fewer than usize::MAX ingestors");
        }
        quiesced
    }

    /// Releases the memory-pressure quiesce of one paused ingestor, and reports whether one was
    /// paused.
    pub(crate) async fn resume_one_ingestor_after_memory_pressure(&self) -> bool {
        let Some(key) = self
            .inner
            .memory_pressure
            .next_to_resume(&self.inner.ingestor_quiescence)
        else {
            return false;
        };
        let released = self.release_ingestor_quiesce(
            &key.entity.domain,
            &IngestorName::from(key.entity.identifier()),
            key.unit,
            IngestorQuiesceCause::MemoryPressure,
        );
        if released {
            info!(
                domain = key.entity.domain.as_str(),
                ingestor = key.entity.identifier().as_str(),
                "resumed ingestor after memory pressure"
            );
        }
        true
    }

    pub(crate) fn ingestors_paused_for_memory_pressure(&self) -> bool {
        self.inner.memory_pressure.is_paused()
    }
}

/// Whether memory pressure pauses this node's ingestors, and the one lock every decision about it
/// takes.
///
/// A starting ingestor registers its quiesce control before it reads the pause under the lock. A
/// pause marks itself and collects every registered control under the lock, and resuming clears it
/// under the lock only once no registered control is still paused by it. A starting ingestor is
/// therefore among the controls a pause engages, or engages itself because it observes the pause,
/// or observes no pause; and no control is left paused by memory pressure once the pause is clear.
#[derive(Debug, Default)]
pub(in crate::runtime) struct MemoryPressurePause {
    paused: nervix_primitives::sync::blocking::Mutex<bool>,
}

/// The quiesce controls of a node's ingestors, as the runtime registers them.
type IngestorQuiesceControls = DashMap<DomainNodeUnitRef, Arc<IngestorQuiesceControl>, RandomState>;

/// One registered quiesce control, and the ingestor it belongs to.
struct RegisteredQuiesceControl {
    key: DomainNodeUnitRef,
    control: Arc<IngestorQuiesceControl>,
}

impl MemoryPressurePause {
    fn is_paused(&self) -> bool {
        *self.paused.lock()
    }

    /// Engages `control`, which its ingestor has just registered, when memory pressure pauses
    /// ingestors.
    fn engage_if_paused(&self, control: &IngestorQuiesceControl) {
        let paused = self.paused.lock();
        if *paused {
            control.engage(IngestorQuiesceCause::MemoryPressure);
        }
    }

    /// Marks ingestors paused, and returns every control registered by then, which the caller
    /// engages.
    fn pause(&self, controls: &IngestorQuiesceControls) -> Vec<RegisteredQuiesceControl> {
        let mut paused = self.paused.lock();
        *paused = true;
        controls
            .iter()
            .map(|entry| RegisteredQuiesceControl {
                key: entry.key().clone(),
                control: entry.value().clone(),
            })
            .collect()
    }

    /// The registered ingestor to resume next, the first in key order that memory pressure still
    /// pauses, or `None` once it pauses none, which clears the pause.
    fn next_to_resume(&self, controls: &IngestorQuiesceControls) -> Option<DomainNodeUnitRef> {
        let mut paused = self.paused.lock();
        let mut next: Option<DomainNodeUnitRef> = None;
        for entry in controls.iter() {
            if !entry.value().paused_by_memory_pressure() {
                continue;
            }
            let earlier = match &next {
                Some(current) => entry.key() < current,
                None => true,
            };
            if earlier {
                next = Some(entry.key().clone());
            }
        }
        if next.is_none() {
            *paused = false;
        }
        next
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks endpoint quiesce through the production control"
    )
)]
#[path = "ingestor_quiesce_endpoint_tests.rs"]
mod endpoint_tests;

#[cfg(all(test, feature = "loom"))]
#[path = "ingestor_quiesce_endpoint_loom_models.rs"]
mod endpoint_loom_models;

#[cfg(all(test, feature = "shuttle"))]
#[path = "ingestor_quiesce_shuttle_tests.rs"]
mod shuttle_checks;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow, IngestorName, ModelKind};
    use nervix_primitives::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        watch,
    };
    use tracing::instrument::WithSubscriber as _;

    use super::*;
    use crate::captured_logs::CapturedLogs;

    #[test]
    fn domain_pause_release_logs_only_an_engaged_pause() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control =
            test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Suspend);
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor),
            Unit::SINGLE,
        );
        runtime
            .inner
            .ingestor_quiescence
            .insert(key, control.clone());

        let logs = CapturedLogs::of(|| runtime.release_domain_ingestor_quiesce(&domain));
        assert_eq!(control.cause(), None);
        assert_eq!(control.mode(), IngestQuiesceMode::Suspend);
        assert!(
            !logs.contains(" INFO "),
            "a domain pause that never engaged must produce no info log: {logs}"
        );

        control.engage(IngestorQuiesceCause::DomainPause);
        assert_eq!(control.cause(), Some(IngestorQuiesceCause::DomainPause));
        let logs = CapturedLogs::of(|| {
            runtime.release_domain_ingestor_quiesce(&domain);
            runtime.release_domain_ingestor_quiesce(&domain);
        });
        assert_eq!(control.cause(), None);
        let mut lines = logs.lines().filter(|line| line.contains(" INFO "));
        let Some(line) = lines.next() else {
            panic!("the engaged pause must log its release: {logs}");
        };
        assert!(line.contains("ingestor left quiesce"), "{line}");
        assert!(line.contains("cause=\"domain pause\""), "{line}");
        assert!(lines.next().is_none(), "the pause released once: {logs}");
    }

    #[test]
    fn ownership_handoff_stops_new_intake_and_dispatches_already_admitted_payloads() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control =
            test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Drop);
        control.engage(IngestorQuiesceCause::OwnershipHandoff);

        assert!(control.should_skip_poll());
        assert!(control.should_suspend_intake());
        assert_eq!(control.endpoint_admission(), Err(None));
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"admitted",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(1),
                ),
                false,
            ),
            IngestorQuiesceIntake::Dispatch(_)
        ));
        assert_eq!(control.counters().dropped_total, 0);

        control.release(IngestorQuiesceCause::OwnershipHandoff);
        assert!(!control.should_skip_poll());
    }

    #[test]
    fn shutdown_stops_new_intake_whatever_the_declared_quiesce_mode() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain,
            &ingestor,
            IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        );
        control.engage(IngestorQuiesceCause::EntityHold);
        control.engage(IngestorQuiesceCause::Shutdown);

        assert_eq!(control.cause(), Some(IngestorQuiesceCause::Shutdown));
        assert!(control.should_skip_poll());
        assert!(control.should_suspend_intake());
        assert_eq!(control.endpoint_admission(), Err(None));
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"admitted",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(1),
                ),
                false,
            ),
            IngestorQuiesceIntake::Dispatch(_)
        ));
        assert_eq!(control.counters().buffered_records, 0);

        control.release(IngestorQuiesceCause::EntityHold);
        assert_eq!(control.cause(), Some(IngestorQuiesceCause::Shutdown));
    }

    #[test]
    fn quiesce_buffer_enforces_drop_oldest_per_instance() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain,
            &ingestor,
            IngestQuiesceMode::Buffer {
                max_size: "5B".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        );
        control.engage(IngestorQuiesceCause::EntityHold);

        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"one",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(1),
                ),
                false,
            ),
            IngestorQuiesceIntake::Buffered
        ));
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"two",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(2),
                ),
                false,
            ),
            IngestorQuiesceIntake::Buffered
        ));
        assert_eq!(control.counters().buffered_records, 1);
        assert_eq!(control.counters().buffered_bytes, 3);
        assert_eq!(control.counters().dropped_total, 1);

        control.release(IngestorQuiesceCause::EntityHold);
        let retained = control
            .take_buffered()
            .assured("drop-oldest intake retains the newest payload")
            .finish();
        assert_eq!(retained.payload(), b"two");
        assert_eq!(retained.observed_at(), Timestamp::from_unix_nanos(2));
    }

    #[test]
    fn connector_replacement_waits_when_the_active_hold_mode_is_not_supported() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain,
            &ingestor,
            IngestQuiesceMode::EndpointBuffer {
                max_size: "1KiB".to_string(),
                response: nervix_models::EndpointPauseResponse::Immediate,
            },
        );
        control.engage(IngestorQuiesceCause::EntityHold);
        control.update_declared_mode(&IngestQuiesceMode::Suspend, false);

        assert!(control.should_suspend_intake());
        control.release(IngestorQuiesceCause::EntityHold);
        assert_eq!(control.mode(), IngestQuiesceMode::Suspend);
        assert!(!control.should_suspend_intake());
    }

    #[test]
    fn memory_pressure_turns_buffer_into_zero_capacity_without_losing_existing_payloads() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain,
            &ingestor,
            IngestQuiesceMode::Buffer {
                max_size: "1KiB".to_string(),
                overflow: IngestQuiesceOverflow::DropNewest,
            },
        );
        control.engage(IngestorQuiesceCause::EntityHold);
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"retained",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(1),
                ),
                false,
            ),
            IngestorQuiesceIntake::Buffered
        ));

        control.engage(IngestorQuiesceCause::MemoryPressure);
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"discarded",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(2),
                ),
                false,
            ),
            IngestorQuiesceIntake::Dropped
        ));
        assert_eq!(control.counters().buffered_records, 1);
        assert_eq!(control.counters().dropped_total, 1);

        control.release(IngestorQuiesceCause::MemoryPressure);
        control.release(IngestorQuiesceCause::EntityHold);
        assert_eq!(
            control
                .take_buffered()
                .expect("pre-pressure payload should remain")
                .finish()
                .payload(),
            b"retained"
        );
    }

    /// Retain `payloads` for instance 0 of `control` while it is quiesced, then release it.
    fn retain_while_quiesced(control: &IngestorQuiesceControl, payloads: &[&[u8]]) {
        control.engage(IngestorQuiesceCause::EntityHold);
        for (arrival, payload) in (1_i64..).zip(payloads) {
            let intake = control.intake(
                BufferedIngestPayload::new(
                    payload,
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(arrival),
                ),
                false,
            );
            assert!(matches!(intake, IngestorQuiesceIntake::Buffered));
        }
        control.release(IngestorQuiesceCause::EntityHold);
    }

    #[test]
    fn a_payload_out_for_delivery_stays_counted_until_it_leaves_the_buffer() {
        let runtime = Runtime::default();
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain("default"),
            &named("paused_ingestor"),
            IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        );
        retain_while_quiesced(&control, &[b"one", b"two"]);
        let retained = control.counters();
        assert_eq!(retained.buffered_records, 2);
        assert_eq!(retained.buffered_bytes, 6);

        let delivery = control
            .take_buffered()
            .assured("a released control hands out its oldest retained payload");
        assert_eq!(delivery.payload().payload(), b"one");
        assert_eq!(control.counters(), retained);
        assert!(
            control.take_buffered().is_none(),
            "nothing behind a payload out for delivery is handed out"
        );

        drop(delivery);
        assert_eq!(
            control.counters(),
            retained,
            "a delivery that ends without the payload leaving returns it counted as it was"
        );
        let delivered = control
            .take_buffered()
            .assured("a returned payload is back at the front")
            .finish();
        assert_eq!(delivered.payload(), b"one");
        assert_eq!(control.counters().buffered_records, 1);
        assert_eq!(control.counters().buffered_bytes, 3);

        let delivered = control
            .take_buffered()
            .assured("the next payload is handed out once the first left")
            .finish();
        assert_eq!(delivered.payload(), b"two");
        assert_eq!(control.counters(), IngestorQuiesceCounters::default());
    }

    #[test]
    fn overflow_never_evicts_a_payload_out_for_delivery() {
        let runtime = Runtime::default();
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain("default"),
            &named("paused_ingestor"),
            IngestQuiesceMode::Buffer {
                max_size: "5B".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        );
        retain_while_quiesced(&control, &[b"abc"]);
        let delivery = control
            .take_buffered()
            .assured("a released control hands out its retained payload");

        // A quiesce that engages while the payload is out retains behind it, within the bytes it
        // still holds.
        control.engage(IngestorQuiesceCause::EntityHold);
        let behind = |payload: &[u8]| {
            control.intake(
                BufferedIngestPayload::new(
                    payload,
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(2),
                ),
                false,
            )
        };
        assert!(matches!(behind(b"de"), IngestorQuiesceIntake::Buffered));
        assert!(
            matches!(behind(b"fgh"), IngestorQuiesceIntake::Dropped),
            "evicting every payload but the one out for delivery leaves no room, so the newest \
             goes"
        );
        assert!(
            matches!(behind(b"f"), IngestorQuiesceIntake::Buffered),
            "evicting the payload behind the delivery makes room"
        );
        let counters = control.counters();
        assert_eq!(counters.buffered_records, 2);
        assert_eq!(counters.buffered_bytes, 4);
        assert_eq!(counters.dropped_total, 2);

        drop(delivery);
        control.release(IngestorQuiesceCause::EntityHold);
        let first = control
            .take_buffered()
            .assured("the returned payload is still the oldest")
            .finish();
        assert_eq!(first.payload(), b"abc");
        let second = control
            .take_buffered()
            .assured("the payload retained behind it follows")
            .finish();
        assert_eq!(second.payload(), b"f");
        assert!(control.take_buffered().is_none());
        assert_eq!(control.counters().buffered_bytes, 0);
    }

    #[test]
    fn termination_discards_a_payload_out_for_delivery_once() {
        let runtime = Runtime::default();
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain("default"),
            &named("paused_ingestor"),
            IngestQuiesceMode::EndpointBuffer {
                max_size: "1MiB".to_string(),
                response: nervix_models::EndpointPauseResponse::Immediate,
            },
        );
        retain_while_quiesced(&control, &[b"one", b"two"]);
        let delivery = control
            .take_buffered()
            .assured("a released control hands out its oldest retained payload");

        control.terminate(IngestorQuiesceEnd::Stopped);
        assert_eq!(
            control.counters(),
            IngestorQuiesceCounters {
                buffered_records: 0,
                buffered_bytes: 0,
                dropped_total: 2,
                rejected_total: 0,
            }
        );
        drop(delivery);
        assert_eq!(
            control.counters().dropped_total,
            2,
            "a delivery that ends after termination changes nothing the termination counted"
        );
        assert!(control.take_buffered().is_none());
    }

    #[nervix_primitives::test]
    async fn a_delivery_ends_when_its_ingestor_is_quiesced_or_stopped_first() {
        let runtime = Runtime::default();
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain("default"),
            &named("paused_ingestor"),
            IngestQuiesceMode::EndpointBuffer {
                max_size: "1MiB".to_string(),
                response: nervix_models::EndpointPauseResponse::Immediate,
            },
        );
        retain_while_quiesced(&control, &[b"retained"]);
        let (shutdown_tx, shutdown) = watch::channel(false);

        let delivery = control
            .take_buffered()
            .assured("a released control hands out its retained payload");
        assert_eq!(
            delivery.run_until_interrupted(&shutdown, async { 7 }).await,
            Some(7),
            "work that completes first is the delivery's outcome"
        );

        let interrupted = delivery.run_until_interrupted(&shutdown, async {
            control.engage(IngestorQuiesceCause::EntityHold);
            std::future::pending::<()>().await;
        });
        assert_eq!(interrupted.await, None, "a new quiesce ends the delivery");
        drop(delivery);
        control.release(IngestorQuiesceCause::EntityHold);

        let delivery = control
            .take_buffered()
            .assured("an interrupted delivery leaves its payload at the front");
        let stopped = delivery.run_until_interrupted(&shutdown, async {
            shutdown_tx.send_replace(true);
            std::future::pending::<()>().await;
        });
        assert_eq!(stopped.await, None, "a shutdown ends the delivery");
        assert!(
            shutdown
                .has_changed()
                .assured("the test keeps the shutdown sender"),
            "the delivery watched a clone, so the host's receiver still sees the stop as new"
        );
        assert_eq!(delivery.finish().payload(), b"retained");
    }

    #[test]
    fn a_reject_retry_delay_that_names_no_duration_gives_no_hint() {
        assert_eq!(quiesce_retry_after("7s"), Some(Duration::from_secs(7)));
        assert_eq!(quiesce_retry_after("oops"), None);
        assert_eq!(quiesce_retry_after(TOO_LONG_DURATION_TEXT), None);
    }

    #[test]
    fn reject_quiesce_hints_its_retry_delay_through_a_pause_and_memory_pressure() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control = test_ingestor_quiesce_control(
            &runtime,
            &domain,
            &ingestor,
            IngestQuiesceMode::Reject {
                retry_after: "7s".to_string(),
            },
        );
        let retry_after = Duration::from_secs(7);

        control.engage(IngestorQuiesceCause::DomainPause);
        assert!(!control.should_suspend_intake());
        assert!(!control.should_skip_poll());
        assert_eq!(control.endpoint_admission(), Err(Some(retry_after)));
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"paused",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(1),
                ),
                true,
            ),
            IngestorQuiesceIntake::Rejected
        ));

        control.engage(IngestorQuiesceCause::MemoryPressure);
        assert!(!control.should_suspend_intake());
        assert!(control.should_skip_poll());
        assert_eq!(control.endpoint_admission(), Err(Some(retry_after)));
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"pressured",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(2),
                ),
                true,
            ),
            IngestorQuiesceIntake::Rejected
        ));
        assert_eq!(control.counters().rejected_total, 4);
        assert_eq!(control.counters().dropped_total, 0);
    }

    #[test]
    fn memory_pressure_keeps_a_suspended_ingestor_suspended_and_sheds_what_still_arrives() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("paused_ingestor");
        let control =
            test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Suspend);

        control.engage(IngestorQuiesceCause::MemoryPressure);
        assert!(control.should_suspend_intake());
        assert!(control.should_skip_poll());
        assert_eq!(control.endpoint_admission(), Err(None));
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"pressured",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(1),
                ),
                false,
            ),
            IngestorQuiesceIntake::Dropped
        ));
        assert_eq!(control.counters().dropped_total, 1);

        control.release(IngestorQuiesceCause::MemoryPressure);
        control.engage(IngestorQuiesceCause::EntityHold);
        assert!(control.should_suspend_intake());
        assert!(matches!(
            control.intake(
                BufferedIngestPayload::new(
                    b"held",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(2),
                ),
                false,
            ),
            IngestorQuiesceIntake::Dispatch(_)
        ));
        assert_eq!(control.counters().dropped_total, 1);
    }

    /// An ingestor registers its quiesce control before it starts running, so memory pressure that
    /// engages while it starts must still pause it.
    #[nervix_primitives::test]
    async fn memory_pressure_pauses_an_ingestor_that_is_still_starting() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named::<IngestorName>("paused_ingestor");
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            Unit::SINGLE,
        );
        let control =
            test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Suspend);
        runtime
            .inner
            .ingestor_quiescence
            .insert(key.clone(), control.clone());

        runtime.pause_ingestors_for_memory_pressure().await;

        assert_eq!(
            control.cause(),
            Some(IngestorQuiesceCause::MemoryPressure),
            "an ingestor still starting when memory pressure paused ingestors runs unpaused"
        );
    }

    #[nervix_primitives::test]
    async fn memory_pressure_quiesces_registered_ingestors_without_stopping_them() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named::<IngestorName>("paused_ingestor");
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            Unit::SINGLE,
        );
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let stopped = Arc::new(AtomicBool::new(false));
        let task_stopped = stopped.clone();
        let task = nervix_primitives::task::spawn(async move {
            let _ = shutdown_rx.wait_for(|shutdown| *shutdown).await;
            task_stopped.store(true, Ordering::SeqCst);
        });

        runtime.inner.ingestors.insert(
            key.clone(),
            IngestorRuntime {
                shutdown: StdArc::new(shutdown_tx),
                cut: CancellationToken::new(),
                parametrized: Vec::new(),
                tasks: vec![task],
                endpoint_intake: None,
                domain_offsets: None,
            },
        );
        runtime.inner.ingestor_quiescence.insert(
            key.clone(),
            test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Suspend),
        );

        assert_eq!(runtime.pause_ingestors_for_memory_pressure().await, 1);
        assert!(runtime.ingestors_paused_for_memory_pressure());
        assert!(!stopped.load(Ordering::SeqCst));
        assert!(runtime.inner.ingestors.get(&key).is_some());
        assert_eq!(
            runtime
                .inner
                .ingestor_quiescence
                .get(&key)
                .and_then(|control| control.cause()),
            Some(IngestorQuiesceCause::MemoryPressure)
        );
        let resumed = runtime
            .resume_one_ingestor_after_memory_pressure()
            .with_subscriber(CapturedLogs::default().subscriber())
            .await;
        assert!(resumed);
        assert!(
            !runtime.resume_one_ingestor_after_memory_pressure().await,
            "the pause clears once the last ingestor resumes"
        );
        runtime
            .stop_ingestor(&domain, &ingestor)
            .await
            .expect("test ingestor should stop");
    }

    #[nervix_primitives::test]
    async fn memory_pressure_resume_clears_pause_when_no_ingestors_are_pending() {
        let runtime = Runtime::default();

        assert_eq!(runtime.pause_ingestors_for_memory_pressure().await, 0);
        assert!(runtime.ingestors_paused_for_memory_pressure());
        assert!(!runtime.resume_one_ingestor_after_memory_pressure().await);
        assert!(!runtime.ingestors_paused_for_memory_pressure());
    }
}
