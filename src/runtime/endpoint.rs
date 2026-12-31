//! Server endpoint routes and the request path of endpoint ingestors.
//!
//! Layer: data plane.
//! - **Owns.** Resolving a request's host and path to a route, its exposition registry or its bound
//!   ingestors, the metadata a request or a WebSocket frame hands those ingestors, request admission,
//!   the endpoint buffer, rejection with a retry delay, per-request dispatch, response disposition,
//!   and the outcome each bound ingestor counts a request under.
//! - **Depends on.** The request intakes endpoint ingestors bind, their retained request counters,
//!   Arrow decoding and actual-UTC observation.
//! - **Must not know.** When a route is bound or unbound, which the endpoint ingestor owns; Plexus
//!   parsing, placement policy or consensus storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{borrow::Cow, net::SocketAddr};

use nervix_connector::{
    IngestMessageMetadata, IngestMetadataRow, IngestMetadataValues, physical_time::actual_utc_now,
};
use nervix_models::{ConnectorKind, EndpointKind, WebsocketsFrameType};
use nervix_primitives::{sync::StdArc, task::TaskTrackerToken, time::Instant};

use super::{
    endpoint_acknowledgement::{
        EndpointAdmissionRefusal, EndpointInputRefusal, EndpointRequestWindow,
    },
    endpoint_pause::await_acknowledgement,
    endpoint_route_table::{EndpointHandoff, EndpointIntakeLease, SeatAdmission},
    ingest_group::IngestGroupError,
    ingestor_quiesce::EndpointPauseIntake,
    signaling_protocols::{DomainSignalingProtocols, InstalledSignalingProtocol},
    *,
};
use crate::{
    metrics::{EndpointIntakeOutcome, IngestorEndpointMetrics},
    registry::PlannedEndpoint,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct HttpRouteKey {
    pub(super) host: String,
    pub(super) path: String,
}

#[derive(Debug, Clone)]
pub(super) struct EndpointRoute {
    pub(super) path: String,
    pub(super) hostnames: Vec<String>,
    pub(super) kind: RoutedEndpoint,
}

impl EndpointRoute {
    /// What `planned` declares, opening with the protocol of `protocols` it names. None when they
    /// hold no protocol under that name.
    pub(super) fn declared(
        planned: &PlannedEndpoint,
        protocols: &DomainSignalingProtocols,
        exposition_registry: Option<
            StdArc<nervix_connector_prometheus::PrometheusExpositionRegistry>,
        >,
    ) -> Option<Self> {
        let kind = match &planned.kind {
            EndpointKind::Http => RoutedEndpoint::Http,
            EndpointKind::Websockets { signaling_protocol } => {
                let signaling_protocol = match signaling_protocol {
                    None => None,
                    Some(name) => Some(protocols.installed(name)?.clone()),
                };
                RoutedEndpoint::Websockets { signaling_protocol }
            }
            EndpointKind::Prometheus => {
                RoutedEndpoint::Prometheus(exposition_registry.unwrap_or_default())
            }
        };
        Some(Self {
            path: planned.path.clone(),
            hostnames: planned.hostnames.clone(),
            kind,
        })
    }

    /// The route of each hostname the endpoint is reached under, as requests resolve it.
    pub(super) fn published(&self) -> impl Iterator<Item = (HttpRouteKey, RoutedEndpoint)> + '_ {
        self.hostnames.iter().map(|host| {
            (
                HttpRouteKey {
                    host: host.clone(),
                    path: self.path.clone(),
                },
                self.kind.clone(),
            )
        })
    }
}

/// The installed behavior of a route, shared by all names through which its endpoint is reached.
#[derive(Debug, Clone)]
pub(super) enum RoutedEndpoint {
    Http,
    Websockets {
        signaling_protocol: Option<InstalledSignalingProtocol>,
    },
    Prometheus(StdArc<nervix_connector_prometheus::PrometheusExpositionRegistry>),
}

impl RoutedEndpoint {
    pub(super) fn endpoint_type(&self) -> EndpointType {
        match self {
            Self::Http => EndpointType::Http,
            Self::Websockets { .. } => EndpointType::Websockets,
            Self::Prometheus(_) => EndpointType::Prometheus,
        }
    }

    pub(super) fn signaling_protocol(&self) -> Option<&InstalledSignalingProtocol> {
        match self {
            Self::Websockets { signaling_protocol } => signaling_protocol.as_ref(),
            Self::Http | Self::Prometheus(_) => None,
        }
    }

    pub(super) fn prometheus_registry(
        &self,
    ) -> Option<&StdArc<nervix_connector_prometheus::PrometheusExpositionRegistry>> {
        match self {
            Self::Prometheus(registry) => Some(registry),
            Self::Http | Self::Websockets { .. } => None,
        }
    }
}

impl PartialEq for RoutedEndpoint {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Http, Self::Http) => true,
            (
                Self::Websockets {
                    signaling_protocol: left,
                },
                Self::Websockets {
                    signaling_protocol: right,
                },
            ) => left == right,
            (Self::Prometheus(left), Self::Prometheus(right)) => StdArc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl Eq for RoutedEndpoint {}

/// The intake one ingestor admits an endpoint's requests through, bound to every route the
/// endpoint publishes. While no copy of the ingestor runs, a stand-in has its place: the same
/// intake without a graph, which admits requests only into the ingestor's quiesce, for its next
/// copy.
pub(crate) struct EndpointIngestBinding {
    pub(super) request: EndpointRequestPolicy,
    /// The ingestor's quiesce, which outlives its copies.
    pub(super) quiesce: Arc<IngestorQuiesceControl>,
    /// Counts the header values of the requests and WebSocket upgrades routed to the ingestor that
    /// are not UTF-8, which it does not read.
    pub(super) header_values_dropped: prometheus::IntCounter,
    /// Counts every request and WebSocket frame this ingestor answers once, under its outcome.
    pub(super) requests: IngestorEndpointMetrics,
    /// What the listener reserves and counts a request's body or a WebSocket frame through for this
    /// ingestor, whichever copy of it takes the payload.
    pub(super) executor: Executor,
    /// What a running copy of the ingestor hands a request's records to its graph with. A stand-in
    /// has none.
    pub(super) graph: Option<EndpointGraphIntake>,
}

/// What a running copy of an endpoint ingestor hands a request's records to its graph with.
pub(crate) struct EndpointGraphIntake {
    pub(super) intake: RequestIntake,
    pub(super) codec: Arc<CompiledCodec>,
    /// Consumes a body the ingestor's codec refuses.
    pub(super) decode_rejections: DecodeRejections,
    pub(super) unfolding_refused: prometheus::IntCounter,
}

/// What lets a request that went in live finish through a planned operation, held until the
/// request's last rows are in the graph.
struct AdmittedRequest {
    /// Counts the request among its ingestor's work, which a drain, an ownership handoff and a
    /// graceful stop wait for.
    _work: NodeQuiesceWorkGuard,
    /// Keeps the ingestor's routes alive while the ingestor ends.
    _handoff: TaskTrackerToken,
}

impl EndpointIngestBinding {
    /// The stand-in this running copy leaves on its routes when it closes: the copy's request
    /// policy, counters and quiesce, without its graph.
    fn stand_in(&self) -> Self {
        Self {
            request: self.request.clone(),
            quiesce: self.quiesce.clone(),
            header_values_dropped: self.header_values_dropped.clone(),
            requests: self.requests.clone(),
            executor: self.executor.clone(),
            graph: None,
        }
    }

    /// Why this ingestor cannot take a request now, before the request's body is read, or `None`
    /// when it can. Nothing is counted: the request is counted once, where it is answered.
    fn refusal(&self) -> Option<EndpointBindingRefusal> {
        let availability = match self.graph {
            Some(_) => self.quiesce.endpoint_availability(),
            None => self.quiesce.stand_in_availability(),
        };
        if let Err(retry_after) = availability {
            return Some(EndpointBindingRefusal::Quiesced { retry_after });
        }
        if !self.request.has_capacity() {
            return Some(EndpointBindingRefusal::WindowFull);
        }
        None
    }
}

/// Why one ingestor bound to a route cannot take a request before the request's body is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndpointBindingRefusal {
    /// Its quiesce refuses new intake, naming the delay its sender may retry after where it
    /// declares one.
    Quiesced { retry_after: Option<Duration> },
    /// Every slot of its response window is taken.
    WindowFull,
}

impl EndpointBindingRefusal {
    /// The refusal an acknowledged ingestor answers the request with.
    fn admission_refusal(self) -> EndpointAdmissionRefusal {
        match self {
            Self::Quiesced { .. } => EndpointAdmissionRefusal::Suspended,
            Self::WindowFull => EndpointAdmissionRefusal::WindowFull,
        }
    }

    /// The delay an unacknowledged ingestor's refusal names for a retry.
    fn retry_after(self) -> Option<Duration> {
        match self {
            Self::Quiesced { retry_after } => retry_after,
            Self::WindowFull => None,
        }
    }

    /// The outcome the ingestor counts the refused request under.
    fn counted(self) -> EndpointIntakeOutcome {
        match self {
            Self::Quiesced { .. } => EndpointIntakeOutcome::Refused,
            Self::WindowFull => EndpointIntakeOutcome::Busy,
        }
    }
}

/// One ingestor of a route that refuses a request before it is read.
struct RefusedIntake {
    lease: EndpointIntakeLease<EndpointIngestBinding>,
    refusal: EndpointBindingRefusal,
}

/// The metadata an `HTTP ENDPOINT` ingestor declares, as one admitted request carries it.
///
/// It hands its values over in the order the entity declares them: the method, path and query the
/// request named, the address of the peer that sent it and the host it was routed by.
pub(crate) struct HttpEndpointRequestMetadata<'a> {
    method: &'a str,
    path: &'a str,
    query: Option<&'a str>,
    remote_addr: SocketAddr,
    host: Cow<'a, str>,
    payload_bytes: usize,
}

impl<'a> HttpEndpointRequestMetadata<'a> {
    /// The metadata of a request that `remote_addr` sent with `method` for `path` and `query`,
    /// whose `Host` value is read as routing reads it: in ASCII lowercase and without its port.
    pub(crate) fn new(
        method: &'a str,
        path: &'a str,
        query: Option<&'a str>,
        remote_addr: SocketAddr,
        host: &'a str,
        payload_bytes: usize,
    ) -> Self {
        Self {
            method,
            path,
            query,
            remote_addr,
            host: normalize_http_host(host),
            payload_bytes,
        }
    }
}

impl IngestMessageMetadata for HttpEndpointRequestMetadata<'_> {
    fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        values.string(self.method);
        values.string(self.path);
        match self.query {
            Some(query) => values.string(query),
            None => values.absent(),
        }
        values.rendered(&self.remote_addr);
        values.string(&self.host);
        values.rendered(&self.remote_addr.ip());
    }
}

/// The metadata a `WEBSOCKETS ENDPOINT` ingestor declares, as one data frame carries it.
///
/// It hands its values over in the order the entity declares them: the frame's kind, the address of
/// the peer that opened its connection and the path the connection's upgrade request named.
pub(crate) struct WebsocketsEndpointFrameMetadata<'a> {
    pub(crate) frame_type: WebsocketsFrameType,
    pub(crate) remote_addr: SocketAddr,
    pub(crate) path: &'a str,
    pub(crate) payload_bytes: usize,
}

impl IngestMessageMetadata for WebsocketsEndpointFrameMetadata<'_> {
    fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        values.string(self.frame_type.as_ref());
        values.rendered(&self.remote_addr);
        values.string(self.path);
        values.rendered(&self.remote_addr.ip());
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct EndpointAdmission {
    pub(in crate::runtime) accepted: usize,
    pub(in crate::runtime) rejected: usize,
    pub(crate) retry_after: Option<Duration>,
    pub(in crate::runtime) pause_buffer_full: bool,
    pub(crate) interrupted: bool,
}

impl EndpointAdmission {
    pub(crate) fn is_accepted(self) -> bool {
        self.accepted > 0 && !self.interrupted
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndpointDispatchOutcome {
    NoAck(EndpointAdmission),
    Ack(EndpointRequestReply),
}

impl EndpointDispatchOutcome {
    pub(crate) fn is_accepted(self) -> bool {
        match self {
            Self::NoAck(admission) => admission.is_accepted(),
            Self::Ack(reply) => reply.outcome == EndpointRequestOutcome::Completed,
        }
    }

    pub(crate) fn acknowledgement(self) -> Option<EndpointRequestReply> {
        match self {
            Self::NoAck(_) => None,
            Self::Ack(reply) => Some(reply),
        }
    }

    pub(crate) fn pause_buffer_full(self) -> bool {
        match self {
            Self::NoAck(admission) => admission.pause_buffer_full && !admission.is_accepted(),
            Self::Ack(reply) => reply.outcome.pause_buffer_full(),
        }
    }
}

/// What one `MODE NO ACK` ingestor made of one request or WebSocket frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndpointNoAckIntake {
    /// It dispatched the payload into its graph.
    Dispatched,
    /// Its dispatch into the graph failed after its codec decoded the payload, which it reported.
    DispatchFailed,
    /// The runtime cut the handoff after taking the request. Some records may have reached the graph.
    Interrupted,
    /// Its codec refused the payload, which it consumed as a decode rejection.
    DecodeRejected,
    /// Its endpoint buffer retained the payload until it resumes.
    Buffered,
    /// The pause buffer could not take this payload.
    PauseBufferFull,
    /// The node's bounded execution could not take the payload's unfolding now. Nothing judged
    /// the payload, so its sender is told to send it again.
    NotAdmitted,
    /// Its quiesce refused the payload, naming the delay its sender may retry after where it
    /// declares one.
    Refused { retry_after: Option<Duration> },
    /// It gave this input up while the payload waited in its quiesce, so it never took the payload.
    InputRetired,
}

impl EndpointNoAckIntake {
    /// The ingestor's share of the route's answer. A cut handoff has an uncertain outcome.
    fn admission(self) -> EndpointAdmission {
        match self {
            Self::Dispatched | Self::DispatchFailed | Self::DecodeRejected | Self::Buffered => {
                EndpointAdmission {
                    accepted: 1,
                    ..EndpointAdmission::default()
                }
            }
            Self::Interrupted => EndpointAdmission {
                accepted: 1,
                interrupted: true,
                ..EndpointAdmission::default()
            },
            Self::NotAdmitted | Self::InputRetired => EndpointAdmission {
                rejected: 1,
                ..EndpointAdmission::default()
            },
            Self::PauseBufferFull => EndpointAdmission {
                rejected: 1,
                pause_buffer_full: true,
                ..EndpointAdmission::default()
            },
            Self::Refused { retry_after } => EndpointAdmission {
                rejected: 1,
                retry_after,
                ..EndpointAdmission::default()
            },
        }
    }

    /// The outcome the ingestor counts the payload under.
    fn counted(self) -> EndpointIntakeOutcome {
        match self {
            Self::Dispatched | Self::Buffered => EndpointIntakeOutcome::Accepted,
            Self::DispatchFailed | Self::Interrupted => EndpointIntakeOutcome::ProcessingFailed,
            Self::DecodeRejected => EndpointIntakeOutcome::DecodeRejected,
            Self::NotAdmitted => EndpointIntakeOutcome::NotAdmitted,
            Self::Refused { .. } | Self::PauseBufferFull | Self::InputRetired => {
                EndpointIntakeOutcome::Refused
            }
        }
    }
}

/// One ingestor's share in what the sender of a request or WebSocket frame is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EndpointShare {
    /// What the ingestor made of the payload.
    Decided(EndpointDispatchOutcome),
    /// The refusal of an ingestor that gave the endpoint up while the payload waited in its
    /// quiesce, as when a statement dropped it. It never takes the payload, and nothing is owed to
    /// it.
    Retired(EndpointDispatchOutcome),
}

impl From<EndpointRequestReply> for EndpointShare {
    fn from(reply: EndpointRequestReply) -> Self {
        let retired = EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::InputRetired);
        let told = EndpointDispatchOutcome::Ack(reply);
        if reply.outcome == retired {
            return Self::Retired(told);
        }
        Self::Decided(told)
    }
}

impl From<EndpointNoAckIntake> for EndpointShare {
    fn from(intake: EndpointNoAckIntake) -> Self {
        let told = EndpointDispatchOutcome::NoAck(intake.admission());
        if intake == EndpointNoAckIntake::InputRetired {
            return Self::Retired(told);
        }
        Self::Decided(told)
    }
}

impl EndpointShare {
    /// Whether the ingestors that gave the endpoint up have a part in what `client` is told. The
    /// ones that stay tell it what became of its payload, so the others have none while one of them
    /// stays. The client of a connection waits for the answer to its frame, though: when only
    /// ingestors that gave the endpoint up would have answered it, their refusal does.
    fn retired_have_a_part(client: EndpointType, shares: &[Self]) -> bool {
        let mut decided = false;
        let mut decided_answers = false;
        let mut retired_answers = false;
        for share in shares {
            match share {
                Self::Decided(told) => {
                    decided = true;
                    decided_answers |= told.acknowledgement().is_some();
                }
                Self::Retired(told) => retired_answers |= told.acknowledgement().is_some(),
            }
        }
        match client {
            EndpointType::Http => !decided,
            EndpointType::Websockets => !decided || (retired_answers && !decided_answers),
            EndpointType::Prometheus => false,
        }
    }
}

pub(crate) type ResolvedEndpointRoute = Arc<EndpointIntakeRoute<EndpointIngestBinding>>;

#[derive(Clone, Copy)]
pub(crate) struct EndpointPayload<'a> {
    pub(crate) bytes: &'a [u8],
    pub(crate) metadata: IngestMetadataRow<'a>,
    pub(crate) received_at: Instant,
}

pub(super) fn normalize_http_host(host: &str) -> Cow<'_, str> {
    let host = host.split(':').next().unwrap_or(host).trim();
    if host.bytes().any(|byte| byte.is_ascii_uppercase()) {
        Cow::Owned(host.to_ascii_lowercase())
    } else {
        Cow::Borrowed(host)
    }
}

impl Runtime {
    /// Ends `binding`, the intake of one copy of an endpoint ingestor, as the copy closes. The
    /// ingestor keeps its seats: a stand-in takes them, so the endpoint's requests and connections
    /// follow the ingestor's quiesce until its next copy binds. The seats end with the ingestor. One
    /// that ended before its copy closed, or whose copy an enforced stop interrupted, has nothing to
    /// hand over.
    pub(super) fn close_endpoint_intake(
        &self,
        binding: &endpoint_route_table::EndpointBinding<EndpointIngestBinding>,
    ) {
        let routes = &self.inner.endpoint_intake_routes;
        if binding.admits() {
            routes.hand_over(binding, binding.intake().stand_in());
        } else {
            routes.unbind(binding);
        }
    }

    pub(crate) fn resolve_endpoint(
        &self,
        host: &str,
        path: &str,
    ) -> EndpointResolution<ResolvedEndpointRoute> {
        self.inner.endpoint_intake_routes.resolve(host, path)
    }
}

impl EndpointIntakeRoute<EndpointIngestBinding> {
    /// Only a route with acknowledged pause buffering reads for peer closure during a reply. A
    /// connection asks for each frame, since the next copy of an ingestor can declare another pause.
    pub(crate) fn holds_frames_in_a_pause(&self) -> bool {
        let client = self.endpoint_type();
        for seat in self.seats() {
            let SeatAdmission::Through(lease) = seat.lease(client) else {
                continue;
            };
            let binding = lease.intake();
            if let EndpointRequestPolicy::Ack(window) = &binding.request
                && (window.retry_after.is_none() || binding.quiesce.has_endpoint_pause_replies())
            {
                return true;
            }
        }
        false
    }

    /// What a request's body or a WebSocket frame is reserved and counted through until the route's
    /// ingestors have answered it, or `None` once all of them ended. They all read one and the same
    /// payload, so it counts once, for the first of them.
    pub(crate) fn intake_executor(&self) -> Option<Executor> {
        let client = self.endpoint_type();
        for seat in self.seats() {
            if let SeatAdmission::Through(lease) = seat.lease(client) {
                return Some(lease.intake().executor.clone());
            }
        }
        None
    }

    /// Refuses unavailable intake before HTTP reads a body or upgrades a WebSocket. Actual
    /// dispatch still acquires its own permit, so racing requests cannot exceed the window.
    ///
    /// A request any ingestor can take is dispatched, and each ingestor counts its outcome there.
    /// Only a request every ingestor refuses is counted here, once for each. An ingestor that ended
    /// after the route was resolved takes no part, and a request that finds none is refused too.
    pub(crate) fn refusal(&self) -> Option<EndpointDispatchOutcome> {
        // Allocated only once an ingestor refuses, so a request that is admitted allocates nothing.
        let mut refused = Vec::new();
        let client = self.endpoint_type();
        for seat in self.seats() {
            let SeatAdmission::Through(lease) = seat.lease(client) else {
                continue;
            };
            // An ingestor that can take the request leaves the route without a refusal, so
            // dispatch decides, and counts, every ingestor's outcome.
            let refusal = lease.intake().refusal()?;
            refused.push(RefusedIntake { lease, refusal });
        }
        let mut outcome = EndpointAdmission::default();
        let mut acknowledgement = None;
        let mut retry_after = Vec::with_capacity(refused.len());
        for RefusedIntake { lease, refusal } in refused {
            outcome.rejected = outcome
                .rejected
                .checked_add(1)
                .assured("endpoint bindings have in-memory owners");
            let binding = lease.intake();
            if let EndpointBindingRefusal::Quiesced { .. } = refusal {
                binding.quiesce.record_rejected(1);
            }
            binding.requests.record(refusal.counted());
            let mut delay = refusal.retry_after();
            if let EndpointRequestPolicy::Ack(window) = &binding.request {
                delay = delay.or(window.retry_after);
                let reply = EndpointRequestReply {
                    outcome: EndpointRequestOutcome::NotAdmitted(refusal.admission_refusal()),
                    retry_after: delay,
                };
                acknowledgement.get_or_insert(reply);
            }
            retry_after.push(delay);
        }
        if !retry_after.is_empty() && retry_after.iter().all(Option::is_some) {
            outcome.retry_after = retry_after.into_iter().flatten().max();
        }
        Some(match acknowledgement {
            Some(reply) => EndpointDispatchOutcome::Ack(reply),
            None => EndpointDispatchOutcome::NoAck(outcome),
        })
    }

    /// Dispatches one request body or WebSocket frame to every ingestor bound to this route, each
    /// reading `metadata`: the values its entity declares and the request's headers.
    #[cfg(test)]
    pub(crate) async fn dispatch(
        &self,
        runtime: &Runtime,
        payload: &[u8],
        metadata: IngestMetadataRow<'_>,
        shutdown: &CancellationToken,
    ) -> EndpointDispatchOutcome {
        self.dispatch_received(
            runtime,
            EndpointPayload {
                bytes: payload,
                metadata,
                received_at: Instant::now(),
            },
            shutdown,
            None,
        )
        .await
    }

    pub(crate) async fn dispatch_received(
        &self,
        runtime: &Runtime,
        payload: EndpointPayload<'_>,
        shutdown: &CancellationToken,
        pause: Option<&EndpointFramePause>,
    ) -> EndpointDispatchOutcome {
        // The transport names the message in diagnostics only. Whatever it is, a message whose
        // unfolding finds every data-path permit held waits for one: an HTTP sender waits on its
        // answer meanwhile, and a WebSocket connection reads nothing further.
        let protocol = self.endpoint_type().connector();
        // Every intake is borrowed before the first dispatch runs, so a frame its client has to send
        // again reached no ingestor.
        let handoffs = self.borrow_for_handoff();
        dispatch_endpoint_bindings(
            self.endpoint_type(),
            handoffs.into_iter().map(|handoff| {
                runtime.dispatch_endpoint_intake(handoff, payload, shutdown, protocol, pause)
            }),
        )
        .await
    }

    /// Counts, for every ingestor bound to this route, the `dropped` header values of one request or
    /// WebSocket upgrade that are not UTF-8, which none of them reads.
    pub(crate) fn count_dropped_header_values(&self, dropped: usize) {
        if dropped == 0 {
            return;
        }
        let client = self.endpoint_type();
        for seat in self.seats() {
            if let SeatAdmission::Through(lease) = seat.lease(client) {
                lease
                    .intake()
                    .header_values_dropped
                    .inc_by(dropped.arch_into());
            }
        }
    }
}

/// Poll every binding together: one downstream consumer may wait for another binding's batch
/// before acknowledging its own. Preserve binding order when selecting the first failure.
///
/// An ingestor that gave the endpoint up while the payload waited in its quiesce leaves what
/// `client` is told to the ingestors that stay. Told that its payload failed, a client would send
/// it again, and they would deliver it twice.
pub(super) async fn dispatch_endpoint_bindings<I>(
    client: EndpointType,
    dispatches: I,
) -> EndpointDispatchOutcome
where
    I: IntoIterator,
    I::Item: std::future::Future<Output = EndpointShare>,
{
    let shares = futures_util::future::join_all(dispatches).await;
    let retired_have_a_part = EndpointShare::retired_have_a_part(client, &shares);
    let mut outcome = EndpointAdmission::default();
    let mut acknowledgement: Option<EndpointRequestReply> = None;
    let mut retry_after = Vec::new();
    for share in shares {
        let dispatched = match share {
            EndpointShare::Decided(dispatched) => dispatched,
            EndpointShare::Retired(refused) if retired_have_a_part => refused,
            EndpointShare::Retired(_) => continue,
        };
        match dispatched {
            EndpointDispatchOutcome::Ack(reply) => {
                outcome.interrupted |= reply.outcome == EndpointRequestOutcome::Interrupted;
                if matches!(reply.outcome, EndpointRequestOutcome::NotAdmitted(_)) {
                    outcome.rejected = outcome
                        .rejected
                        .checked_add(1)
                        .assured("endpoint bindings have in-memory owners");
                } else {
                    outcome.accepted = outcome
                        .accepted
                        .checked_add(1)
                        .assured("endpoint bindings have in-memory owners");
                }
                match &mut acknowledgement {
                    None => acknowledgement = Some(reply),
                    Some(current) if current.outcome == EndpointRequestOutcome::Completed => {
                        *current = reply;
                    }
                    Some(_) => {}
                }
            }
            EndpointDispatchOutcome::NoAck(admission) => {
                outcome.accepted = outcome
                    .accepted
                    .checked_add(admission.accepted)
                    .assured("endpoint bindings have in-memory owners");
                outcome.rejected = outcome
                    .rejected
                    .checked_add(admission.rejected)
                    .assured("endpoint bindings have in-memory owners");
                if admission.rejected > 0 {
                    retry_after.push(admission.retry_after);
                }
                outcome.pause_buffer_full |= admission.pause_buffer_full;
                outcome.interrupted |= admission.interrupted;
            }
        }
    }
    if outcome.accepted == 0 && !retry_after.is_empty() && retry_after.iter().all(Option::is_some) {
        outcome.retry_after = retry_after.into_iter().flatten().max();
    }
    match acknowledgement {
        Some(mut reply) => {
            // A multi-binding request may already have entered another ingestor. It must
            // never tell its sender that no input was admitted in that case.
            if outcome.interrupted {
                reply.outcome = EndpointRequestOutcome::Interrupted;
            } else if outcome.accepted > 0
                && (matches!(reply.outcome, EndpointRequestOutcome::NotAdmitted(_))
                    || (outcome.rejected > 0 && reply.outcome == EndpointRequestOutcome::Completed))
            {
                reply.outcome = EndpointRequestOutcome::ProcessingFailed(
                    nervix_models::ClientProcessingFailure::Rejected,
                );
            }
            EndpointDispatchOutcome::Ack(reply)
        }
        None => EndpointDispatchOutcome::NoAck(outcome),
    }
}

impl Runtime {
    /// Dispatches one request or frame to the intake it borrowed from one seat of its route, and
    /// returns that ingestor's share in what its sender is told.
    async fn dispatch_endpoint_intake(
        &self,
        handoff: EndpointHandoff<EndpointIngestBinding>,
        payload: EndpointPayload<'_>,
        shutdown: &CancellationToken,
        protocol: ConnectorKind,
        pause: Option<&EndpointFramePause>,
    ) -> EndpointShare {
        let EndpointPayload {
            bytes: payload,
            metadata,
            received_at,
        } = payload;
        let EndpointHandoff {
            lease,
            token: handoff,
        } = handoff;
        let binding = lease.intake();
        let quiesce = &binding.quiesce;
        if let EndpointRequestPolicy::Ack(window) = &binding.request {
            let deadline = received_at + window.timeout;
            let (outcome, retry_after) = if let Err(delay) = quiesce.endpoint_admission() {
                (
                    EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::Suspended),
                    delay.or(window.retry_after),
                )
            } else if Instant::now() >= deadline {
                binding
                    .requests
                    .record_pause_refusal(crate::metrics::EndpointPauseRefusal::Deadline);
                (
                    EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::PauseExpired),
                    None,
                )
            } else if let Some(_slot) = window.try_admit() {
                let observed_at = actual_utc_now();
                match endpoint_pause_intake(
                    binding,
                    payload,
                    metadata,
                    observed_at,
                    Some(deadline),
                    pause,
                ) {
                    EndpointPauseIntake::Live(work) => (
                        EndpointRequestWindow::run_admitted_until(
                            async {
                                nervix_primitives::select! {
                                    () = lease.interrupted() => {},
                                    () = shutdown.cancelled() => {},
                                }
                            },
                            nervix_primitives::declare_timer!(
                                deadline,
                                "Bounds the wait by the operation's deadline",
                                nervix_primitives::time::sleep_until(deadline)
                            ),
                            self.dispatch_acknowledged_endpoint_binding(
                                binding.graph.as_ref().assured(LIVE_INTAKE_HAS_A_GRAPH),
                                payload,
                                metadata,
                                observed_at,
                                protocol,
                                AdmittedRequest {
                                    _work: work,
                                    _handoff: handoff,
                                },
                            ),
                        )
                        .await,
                        window.retry_after,
                    ),
                    EndpointPauseIntake::Waiting(wait) => {
                        drop(handoff);
                        if let Some(pause) = pause {
                            pause.observe(&wait);
                        }
                        (wait.finish(shutdown).await, None)
                    }
                    EndpointPauseIntake::Refused { cause, retry_after } => {
                        (EndpointRequestOutcome::NotAdmitted(cause), retry_after)
                    }
                    EndpointPauseIntake::Buffered => {
                        unreachable!(
                            "an acknowledged endpoint's buffer keeps its response until resume"
                        )
                    }
                }
            } else {
                (
                    EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::WindowFull),
                    window.retry_after,
                )
            };
            binding.requests.record(outcome.counted());
            return EndpointShare::from(EndpointRequestReply {
                outcome,
                retry_after,
            });
        }
        let observed_at = actual_utc_now();
        let admission = endpoint_pause_intake(binding, payload, metadata, observed_at, None, pause);
        let intake = match admission {
            EndpointPauseIntake::Live(work) => {
                let _admitted = AdmittedRequest {
                    _work: work,
                    _handoff: handoff,
                };
                let graph = binding.graph.as_ref().assured(LIVE_INTAKE_HAS_A_GRAPH);
                nervix_primitives::select! {
                    biased;
                    () = lease.interrupted() => EndpointNoAckIntake::Interrupted,
                    outcome = self.dispatch_endpoint_binding(
                        graph,
                        payload,
                        metadata,
                        observed_at,
                        protocol,
                    ) => outcome,
                }
            }
            EndpointPauseIntake::Waiting(wait) => {
                drop(handoff);
                match wait.finish(shutdown).await {
                    EndpointRequestOutcome::Completed => EndpointNoAckIntake::Dispatched,
                    EndpointRequestOutcome::Refused(EndpointInputRefusal::Codec) => {
                        EndpointNoAckIntake::DecodeRejected
                    }
                    EndpointRequestOutcome::Refused(EndpointInputRefusal::Route)
                    | EndpointRequestOutcome::ProcessingFailed(_) => {
                        EndpointNoAckIntake::DispatchFailed
                    }
                    EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::InputRetired) => {
                        EndpointNoAckIntake::InputRetired
                    }
                    EndpointRequestOutcome::NotAdmitted(_) => {
                        EndpointNoAckIntake::Refused { retry_after: None }
                    }
                    EndpointRequestOutcome::Interrupted => EndpointNoAckIntake::Interrupted,
                }
            }
            EndpointPauseIntake::Buffered => EndpointNoAckIntake::Buffered,
            EndpointPauseIntake::Refused {
                cause: EndpointAdmissionRefusal::PauseBufferFull,
                ..
            } => EndpointNoAckIntake::PauseBufferFull,
            EndpointPauseIntake::Refused {
                cause: EndpointAdmissionRefusal::InputRetired,
                ..
            } => EndpointNoAckIntake::InputRetired,
            EndpointPauseIntake::Refused { retry_after, .. } => {
                EndpointNoAckIntake::Refused { retry_after }
            }
        };
        binding.requests.record(intake.counted());
        EndpointShare::from(intake)
    }
}

impl Runtime {
    /// The rows at which an ingest group is executed and routed.
    fn ingest_group_row_bound(&self) -> usize {
        self.inner.data_plane.ingest_group_max_rows().arch_into()
    }

    /// Decodes and dispatches the body of one acknowledged request, and answers the request once
    /// its messages were acknowledged.
    ///
    /// The body's messages move on in groups of the normal size while the rest of it is decoded,
    /// every run of them taking a share of the request's root. A body its codec refused before any
    /// message answers at once with the refusal, and one it refused partway answers with it once
    /// the messages before the failure were acknowledged; either is consumed as a decode
    /// rejection.
    ///
    /// `admitted` ends once the last message is dispatched, before the wait for the
    /// acknowledgement: from then on the graph counts the request's messages, and a drain that does
    /// not wait for what the graph holds, as a stop's does not wait for held work, does not wait for
    /// the request either.
    async fn dispatch_acknowledged_endpoint_binding(
        &self,
        graph: &EndpointGraphIntake,
        payload: &[u8],
        metadata: IngestMetadataRow<'_>,
        observed_at: Timestamp,
        protocol: ConnectorKind,
        admitted: AdmittedRequest,
    ) -> EndpointRequestOutcome {
        let intake = &graph.intake;
        let context = &intake.context;
        let mut collector = intake.collector(self, context.output_routes.metadata.clone(), 1);
        let (root, completion) = context.handles.tracked_root();
        let mut root = PayloadRoot::new(root);
        // The listener reserved the body as new work from a source before it read it, and holds
        // that room until the request ends: its decoding is accepted work.
        let mut decoding = BatchDecoding::new(
            &graph.codec,
            [BatchPayload::Lent(payload)],
            self.ingest_group_row_bound(),
            graph.decode_rejections.refused_bytes(&context.ingestor),
        )
        .reserving_as(nervix_execution::DataKind::Completion);
        let mut runs = Vec::new();
        let mut refused = None;
        let mut dispatched = Ok(());
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = match decoding
                .next(self, context.handles.executor(), &mut collector)
                .await
            {
                Ok(event) => event,
                Err(report) => {
                    graph.unfolding_refused.inc();
                    debug!(
                        domain = context.domain.as_str(), ingestor = context.ingestor.as_str(),
                        error = %format_args!("{report:#}"), %protocol,
                        "the node could not unfold an acknowledged endpoint message at all"
                    );
                    root.into_root().ack_success();
                    return EndpointRequestOutcome::NotAdmitted(
                        EndpointAdmissionRefusal::UnfoldingRefused,
                    );
                }
            };
            match event {
                DecodeEvent::Run { messages, .. } => {
                    runs.push(IngestRun {
                        metadata,
                        acks: root.next_run(intake.parametrized_senders.is_empty()),
                        messages,
                    });
                }
                DecodeEvent::Ended { .. } => {}
                DecodeEvent::Failed {
                    ran, report, bytes, ..
                } => {
                    let rejection =
                        DecodeRejection::new(&graph.codec, &metadata, &report, observed_at);
                    // The request answers that its codec refused it, so what the ingestor's arms
                    // send of it waits for nothing the request waits for.
                    graph
                        .decode_rejections
                        .consume(
                            self,
                            &context.domain,
                            &context.ingestor,
                            rejection,
                            RefusedPayload {
                                bytes,
                                metadata: Some(&metadata),
                                acks: AckSet::empty(),
                            },
                        )
                        .await;
                    if !ran {
                        root.into_root()
                            .no_ack("codec refused the endpoint payload");
                        return EndpointRequestOutcome::Refused(EndpointInputRefusal::Codec);
                    }
                    refused = Some(EndpointInputRefusal::Codec);
                }
                DecodeEvent::GroupFull | DecodeEvent::Finished => {
                    let finished = matches!(event, DecodeEvent::Finished);
                    let dispatch = intake
                        .dispatch_runs(self, &mut collector, std::mem::take(&mut runs), observed_at)
                        .await;
                    if let Err(error) = dispatch {
                        dispatched = Err(error);
                        break;
                    }
                    if finished {
                        break;
                    }
                }
            }
        }
        root.into_root().ack_success();
        if let Err(error) = dispatched {
            self.inner.events.report_error(format!(
                "failed to dispatch {protocol} message for ingestor '{}' in domain '{}': {error:#}",
                context.ingestor.as_str(),
                context.domain.as_str(),
            ));
            if handoff_was_interrupted(error.current_context()) {
                return EndpointRequestOutcome::Interrupted;
            }
            return EndpointRequestOutcome::ProcessingFailed(
                nervix_models::ClientProcessingFailure::Rejected,
            );
        }
        if collector.input_refused() {
            return EndpointRequestOutcome::Refused(EndpointInputRefusal::Route);
        }
        drop(admitted);
        nervix_primitives::select! {
            biased;
            outcome = await_acknowledgement(completion) => outcome.refused_after(refused),
            () = intake.quiesce.wait_until_intake_stops() => EndpointRequestOutcome::Interrupted,
        }
    }

    /// Decodes and dispatches the body of one unacknowledged request, its messages in groups of
    /// the normal size while the rest of it is decoded.
    ///
    /// A message waits when decoding needs a data-path permit or room in Data and the Completion
    /// Extra for its next piece. The caller holds the [`AdmittedRequest`] while this runs, so a
    /// drain waits for it and a graceful stop keeps the routes alive. A body its codec refuses is
    /// consumed as a decode rejection.
    async fn dispatch_endpoint_binding(
        &self,
        graph: &EndpointGraphIntake,
        payload: &[u8],
        metadata: IngestMetadataRow<'_>,
        observed_at: Timestamp,
        protocol: ConnectorKind,
    ) -> EndpointNoAckIntake {
        let intake = &graph.intake;
        let context = &intake.context;
        // One request's builders are sized for the single payload this intake decodes; a payload
        // that unfolds into several messages grows them.
        let mut collector = intake.collector(self, context.output_routes.metadata.clone(), 1);
        // The listener reserved the message as new work from a source before it read it, and
        // holds that room until the message is answered: its decoding is accepted work.
        let mut decoding = BatchDecoding::new(
            &graph.codec,
            [BatchPayload::Lent(payload)],
            self.ingest_group_row_bound(),
            graph.decode_rejections.refused_bytes(&context.ingestor),
        )
        .reserving_as(nervix_execution::DataKind::Completion);
        let mut runs = Vec::new();
        let mut rejected = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = match decoding
                .next(self, context.handles.executor(), &mut collector)
                .await
            {
                Ok(event) => event,
                Err(error) => {
                    graph.unfolding_refused.inc();
                    debug!(
                        domain = context.domain.as_str(),
                        ingestor = context.ingestor.as_str(),
                        error = %format_args!("{error:#}"),
                        %protocol,
                        "the node could not unfold an endpoint message at all"
                    );
                    return EndpointNoAckIntake::NotAdmitted;
                }
            };
            match event {
                DecodeEvent::Run { messages, .. } => {
                    runs.push(IngestRun {
                        metadata,
                        acks: AckSet::empty(),
                        messages,
                    });
                }
                DecodeEvent::Ended { .. } => {}
                DecodeEvent::Failed { report, bytes, .. } => {
                    // Sending the body again would only repeat the refusal, so the endpoint accepts
                    // it and consumes it as a decode rejection.
                    let rejection =
                        DecodeRejection::new(&graph.codec, &metadata, &report, observed_at);
                    graph
                        .decode_rejections
                        .consume(
                            self,
                            &context.domain,
                            &context.ingestor,
                            rejection,
                            RefusedPayload {
                                bytes,
                                metadata: Some(&metadata),
                                acks: AckSet::empty(),
                            },
                        )
                        .await;
                    rejected = true;
                }
                DecodeEvent::GroupFull | DecodeEvent::Finished => {
                    let finished = matches!(event, DecodeEvent::Finished);
                    let dispatched = intake
                        .dispatch_runs(self, &mut collector, std::mem::take(&mut runs), observed_at)
                        .await;
                    if let Err(error) = dispatched {
                        let reason = format!("{error:#}");
                        self.inner.events.report_error(format!(
                            "failed to dispatch {protocol} message for ingestor '{}' in domain \
                             '{}': {reason}",
                            context.ingestor.as_str(),
                            context.domain.as_str(),
                        ));
                        warn!(
                            domain = context.domain.as_str(),
                            ingestor = context.ingestor.as_str(),
                            error = %reason,
                            %protocol,
                            "failed to dispatch endpoint message"
                        );
                        if handoff_was_interrupted(error.current_context()) {
                            return EndpointNoAckIntake::Interrupted;
                        }
                        return EndpointNoAckIntake::DispatchFailed;
                    }
                    if finished {
                        break;
                    }
                }
            }
        }
        if rejected {
            return EndpointNoAckIntake::DecodeRejected;
        }
        EndpointNoAckIntake::Dispatched
    }
}

/// Why only a running copy of an ingestor dispatches a request live.
const LIVE_INTAKE_HAS_A_GRAPH: &str =
    "only a running copy's quiesce lets a request in live, and a running copy has its graph";

/// How the ingestor's quiesce takes a complete request that reached `binding`. A running copy can
/// let it in live, counted among its work. A stand-in never does: while the quiesce holds, the mode
/// decides as it does for any request, and while it is open the request waits in the pause buffer
/// for the ingestor's next copy, which delivers it.
///
/// Once one ingestor of a route lets a frame in live, or keeps it without an answer its client
/// waits for, the frame's connection can no longer call it off at the others.
fn endpoint_pause_intake<'a>(
    binding: &'a EndpointIngestBinding,
    payload: &[u8],
    metadata: IngestMetadataRow<'_>,
    observed_at: Timestamp,
    deadline: Option<Instant>,
    frame: Option<&EndpointFramePause>,
) -> EndpointPauseIntake<'a> {
    let quiesce = &binding.quiesce;
    let intake = match &binding.graph {
        Some(graph) => quiesce.pause_endpoint(
            &graph.intake.work,
            payload,
            metadata,
            observed_at,
            deadline,
            frame,
        ),
        None => quiesce.hold_endpoint(payload, metadata, observed_at, deadline, frame),
    };
    if let Some(frame) = frame {
        match &intake {
            EndpointPauseIntake::Live(_) | EndpointPauseIntake::Buffered => frame.record_taken(),
            EndpointPauseIntake::Waiting(_) | EndpointPauseIntake::Refused { .. } => {}
        }
    }
    intake
}

fn handoff_was_interrupted(error: &IngestGroupError) -> bool {
    matches!(
        error,
        IngestGroupError::BranchEntrypointClosed { .. } | IngestGroupError::DomainNotRunning { .. }
    )
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    /// Every verdict of an unacknowledged ingestor answers the request as the route did before it
    /// was counted, and is counted under exactly one outcome.
    #[test]
    fn every_unacknowledged_verdict_is_answered_and_counted_once() {
        let accepted = EndpointAdmission {
            accepted: 1,
            ..EndpointAdmission::default()
        };
        for (verdict, counted) in [
            (
                EndpointNoAckIntake::Dispatched,
                EndpointIntakeOutcome::Accepted,
            ),
            (
                EndpointNoAckIntake::Buffered,
                EndpointIntakeOutcome::Accepted,
            ),
            (
                EndpointNoAckIntake::DispatchFailed,
                EndpointIntakeOutcome::ProcessingFailed,
            ),
            (
                EndpointNoAckIntake::DecodeRejected,
                EndpointIntakeOutcome::DecodeRejected,
            ),
        ] {
            assert_eq!(verdict.admission(), accepted, "{verdict:?}");
            assert_eq!(verdict.counted(), counted, "{verdict:?}");
        }
        for (verdict, counted) in [
            (
                EndpointNoAckIntake::NotAdmitted,
                EndpointIntakeOutcome::NotAdmitted,
            ),
            (
                EndpointNoAckIntake::InputRetired,
                EndpointIntakeOutcome::Refused,
            ),
        ] {
            assert_eq!(
                verdict.admission(),
                EndpointAdmission {
                    rejected: 1,
                    ..EndpointAdmission::default()
                },
                "{verdict:?}"
            );
            assert_eq!(verdict.counted(), counted, "{verdict:?}");
        }
        let interrupted = EndpointNoAckIntake::Interrupted;
        assert!(interrupted.admission().interrupted);
        assert!(!interrupted.admission().is_accepted());
        assert_eq!(
            interrupted.counted(),
            EndpointIntakeOutcome::ProcessingFailed
        );
        let retry_after = Some(Duration::from_secs(3));
        for delay in [retry_after, None] {
            let refused = EndpointNoAckIntake::Refused { retry_after: delay };
            assert_eq!(
                refused.admission(),
                EndpointAdmission {
                    rejected: 1,
                    retry_after: delay,
                    ..EndpointAdmission::default()
                }
            );
            assert_eq!(refused.counted(), EndpointIntakeOutcome::Refused);
        }
    }

    #[nervix_primitives::test]
    async fn a_shared_http_handoff_is_uncertain_if_any_ingestor_was_interrupted() {
        let response = dispatch_endpoint_bindings(
            EndpointType::Http,
            [
                EndpointNoAckIntake::Dispatched,
                EndpointNoAckIntake::Interrupted,
            ]
            .map(|intake| std::future::ready(EndpointShare::from(intake))),
        )
        .await;
        let EndpointDispatchOutcome::NoAck(admission) = response else {
            panic!("both ingestors take the request without graph acknowledgement");
        };
        assert!(admission.interrupted);
        assert!(!admission.is_accepted());
    }

    /// The share of an ingestor that answers a payload with `outcome`.
    fn answered(outcome: EndpointRequestOutcome) -> EndpointShare {
        EndpointShare::from(EndpointRequestReply {
            outcome,
            retry_after: None,
        })
    }

    /// What a payload's sender is told when an ingestor gave the endpoint up while the payload
    /// waited in its quiesce. The ingestors that stay decide, so what one of them delivered counts
    /// as delivered. The refusal stands when none stays, and where a connection's client would
    /// otherwise wait for an answer nobody gives.
    #[nervix_primitives::test]
    async fn an_ingestor_that_gave_the_endpoint_up_leaves_the_answer_to_the_others() {
        let completed = answered(EndpointRequestOutcome::Completed);
        let failed = answered(EndpointRequestOutcome::ProcessingFailed(
            nervix_models::ClientProcessingFailure::AckTimedOut,
        ));
        let refusal = EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::InputRetired);
        let retired = answered(refusal);
        let kept = EndpointShare::from(EndpointNoAckIntake::Buffered);
        let quietly_retired = EndpointShare::from(EndpointNoAckIntake::InputRetired);
        let told = |outcome| {
            EndpointDispatchOutcome::Ack(EndpointRequestReply {
                outcome,
                retry_after: None,
            })
        };
        let taken = EndpointDispatchOutcome::NoAck(EndpointNoAckIntake::Buffered.admission());
        let both = [EndpointType::Http, EndpointType::Websockets];
        for (clients, shares, expected) in [
            (
                both.as_slice(),
                vec![retired, completed],
                told(EndpointRequestOutcome::Completed),
            ),
            (
                both.as_slice(),
                vec![completed, retired, quietly_retired],
                told(EndpointRequestOutcome::Completed),
            ),
            (
                both.as_slice(),
                vec![retired, failed],
                told(EndpointRequestOutcome::ProcessingFailed(
                    nervix_models::ClientProcessingFailure::AckTimedOut,
                )),
            ),
            (both.as_slice(), vec![kept, quietly_retired], taken),
            (both.as_slice(), vec![retired, retired], told(refusal)),
            (&[EndpointType::Http], vec![kept, retired], taken),
            (
                &[EndpointType::Websockets],
                vec![kept, retired],
                told(EndpointRequestOutcome::ProcessingFailed(
                    nervix_models::ClientProcessingFailure::Rejected,
                )),
            ),
        ] {
            for client in clients {
                let answer = dispatch_endpoint_bindings(
                    *client,
                    shares.iter().copied().map(std::future::ready),
                )
                .await;
                assert_eq!(answer, expected, "{client:?}: {shares:?}");
            }
        }
    }

    #[test]
    fn normalize_http_host_strips_port_and_normalizes_case() {
        assert_eq!(normalize_http_host(" Example.COM:8080 "), "example.com");
        assert_eq!(normalize_http_host("api.example.com"), "api.example.com");
        assert!(matches!(
            normalize_http_host(" api.example.com:8080 "),
            Cow::Borrowed("api.example.com")
        ));
    }
}

#[cfg(test)]
#[path = "endpoint_metadata_tests.rs"]
mod metadata_tests;
