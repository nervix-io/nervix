//! HTTP endpoint ingestion boundary: the request path of the endpoint ingestor.
//!
//! Layer: data plane.
//! - **Owns.** Resolving a request's host and path to the endpoint routes and the ingestors bound
//!   to them, the metadata a request or a WebSocket frame hands those ingestors, request admission,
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
use nervix_connector_websockets::CompiledSignalingProtocol;
use nervix_models::{ConnectorKind, WebsocketsFrameType};
use nervix_primitives::{task::TaskTrackerToken, time::Instant};

use super::{
    endpoint_acknowledgement::{
        EndpointAdmissionRefusal, EndpointInputRefusal, EndpointRequestWindow,
    },
    endpoint_pause::await_acknowledgement,
    ingest_group::IngestGroupError,
    ingestor_quiesce::EndpointPauseIntake,
    *,
};
use crate::metrics::{EndpointIntakeOutcome, IngestorEndpointMetrics};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct HttpRouteKey {
    pub(super) host: String,
    pub(super) path: String,
}

#[derive(Debug, Clone)]
pub(super) struct EndpointRoute {
    pub(super) path: String,
    pub(super) hostnames: Vec<String>,
    pub(super) kind: nervix_models::EndpointKind<Arc<CompiledSignalingProtocol>>,
}

/// One instantiated endpoint route as inbound HTTP and WebSocket routing sees it, without the
/// configuration a request never consults.
#[derive(Debug, Clone)]
pub(super) struct RoutedEndpoint {
    pub(super) kind: nervix_models::EndpointKind<Arc<CompiledSignalingProtocol>>,
}

/// The intake one ingestor admits an endpoint's requests through, bound to every route the
/// endpoint publishes while that endpoint ingestor runs.
pub(crate) struct EndpointIngestBinding {
    pub(super) request: EndpointRequestPolicy,
    pub(super) handles: IngestTaskHandles,
    pub(super) quiesce: Arc<IngestorQuiesceControl>,
    pub(super) domain: DomainName,
    pub(super) ingestor: IngestorName,
    pub(super) timestamp_source: Option<IngestTimestampSource>,
    pub(super) output_routes: Arc<BoundIngestorRoutes>,
    pub(super) filter_where: Option<CompiledProgramWithMaterializedInterest>,
    pub(super) codec: Arc<CompiledCodec>,
    pub(super) metrics: MessageMetricsHandle,
    pub(super) parametrized_senders: HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    /// Consumes a body the ingestor's codec refuses.
    pub(super) decode_rejections: DecodeRejections,
    /// Counts the header values of the requests and WebSocket upgrades routed to the ingestor that
    /// are not UTF-8, which it does not read.
    pub(super) header_values_dropped: prometheus::IntCounter,
    pub(super) unfolding_refused: prometheus::IntCounter,
    /// Counts every request and WebSocket frame this ingestor answers once, under its outcome.
    pub(super) requests: IngestorEndpointMetrics,
    /// The work the ingestor's execution unit admitted, which a payload its quiesce let dispatch
    /// joins until it reached its graph, so a drain, an ownership handoff and a graceful stop wait
    /// for it.
    pub(super) work: Arc<NodeQuiesceCounters>,
}

impl EndpointIngestBinding {
    /// Why this ingestor cannot take a request now, before the request's body is read, or `None`
    /// when it can. Nothing is counted: the request is counted once, where it is answered.
    fn refusal(&self) -> Option<EndpointBindingRefusal> {
        if let Err(retry_after) = self.quiesce.endpoint_availability() {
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

/// One ingestor bound to a route that refuses a request before reading it.
enum RefusedBinding {
    /// The ingestor's intake ended after the route was resolved, so nothing of it remains to count
    /// the request.
    Ended,
    /// The running ingestor `binding` refused the request.
    Running {
        binding: StdArc<EndpointIngestBinding>,
        refusal: EndpointBindingRefusal,
    },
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
            Self::NotAdmitted => EndpointAdmission {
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
            Self::Refused { .. } | Self::PauseBufferFull => EndpointIntakeOutcome::Refused,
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
    pub(crate) fn resolve_endpoint(
        &self,
        host: &str,
        path: &str,
    ) -> EndpointResolution<ResolvedEndpointRoute> {
        self.inner.endpoint_intake_routes.resolve(host, path)
    }
}

impl EndpointIntakeRoute<EndpointIngestBinding> {
    /// Only a route with acknowledged pause buffering reads for peer closure during a reply.
    pub(crate) fn holds_frames_in_a_pause(&self) -> bool {
        for lifetime in self.bindings() {
            if let Some(binding) = lifetime.intake().as_deref()
                && let EndpointRequestPolicy::Ack(window) = &binding.request
                && (window.retry_after.is_none() || binding.quiesce.has_endpoint_pause_replies())
            {
                return true;
            }
        }
        false
    }

    /// Refuses unavailable intake before HTTP reads a body or upgrades a WebSocket. Actual
    /// dispatch still acquires its own permit, so racing requests cannot exceed the window.
    ///
    /// A request any ingestor can take is dispatched, and each ingestor counts its outcome there.
    /// Only a request every ingestor refuses is counted here, once for each running ingestor.
    pub(crate) fn refusal(&self) -> Option<EndpointDispatchOutcome> {
        // Allocated only once a binding refuses, so a request that is admitted allocates nothing.
        let mut refused = Vec::new();
        for lifetime in self.bindings() {
            let lease = lifetime.intake();
            let Some(binding) = &*lease else {
                refused.push(RefusedBinding::Ended);
                continue;
            };
            // An ingestor that can take the request leaves the route without a refusal, so
            // dispatch decides, and counts, every ingestor's outcome.
            let refusal = binding.refusal()?;
            refused.push(RefusedBinding::Running {
                binding: binding.clone(),
                refusal,
            });
        }
        let mut outcome = EndpointAdmission::default();
        let mut acknowledgement = None;
        let mut retry_after = Vec::with_capacity(refused.len());
        for binding in refused {
            outcome.rejected = outcome
                .rejected
                .checked_add(1)
                .assured("endpoint bindings have in-memory owners");
            let RefusedBinding::Running { binding, refusal } = binding else {
                retry_after.push(None);
                continue;
            };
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
        let mut dispatches = Vec::with_capacity(self.bindings().len());
        for lifetime in self.bindings() {
            dispatches.push(
                runtime.dispatch_endpoint_intake(lifetime, payload, shutdown, protocol, pause),
            );
        }
        dispatch_endpoint_bindings(dispatches).await
    }

    /// Counts, for every ingestor bound to this route, the `dropped` header values of one request or
    /// WebSocket upgrade that are not UTF-8, which none of them reads.
    pub(crate) fn count_dropped_header_values(&self, dropped: usize) {
        if dropped == 0 {
            return;
        }
        for lifetime in self.bindings() {
            let lease = lifetime.intake();
            if let Some(binding) = lease.as_deref() {
                binding.header_values_dropped.inc_by(dropped.arch_into());
            }
        }
    }
}

/// Poll every binding together: one downstream consumer may wait for another binding's batch
/// before acknowledging its own. Preserve binding order when selecting the first failure.
pub(super) async fn dispatch_endpoint_bindings<I>(dispatches: I) -> EndpointDispatchOutcome
where
    I: IntoIterator,
    I::Item: std::future::Future<Output = EndpointDispatchOutcome>,
{
    let mut outcome = EndpointAdmission::default();
    let mut acknowledgement: Option<EndpointRequestReply> = None;
    let mut retry_after = Vec::new();
    for dispatched in futures_util::future::join_all(dispatches).await {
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
    async fn dispatch_endpoint_intake(
        &self,
        lifetime: &endpoint_route_table::EndpointBinding<EndpointIngestBinding>,
        payload: EndpointPayload<'_>,
        shutdown: &CancellationToken,
        protocol: ConnectorKind,
        pause: Option<&EndpointFramePause>,
    ) -> EndpointDispatchOutcome {
        let EndpointPayload {
            bytes: payload,
            metadata,
            received_at,
        } = payload;
        // An intake that ended after the route was resolved leaves nothing to count the request.
        let Some((lease, handoff)) = lifetime.borrow_for_handoff() else {
            return EndpointDispatchOutcome::NoAck(EndpointAdmission {
                rejected: 1,
                ..EndpointAdmission::default()
            });
        };
        let binding = lease
            .as_deref()
            .assured("a handoff always borrows a present intake");
        if let EndpointRequestPolicy::Ack(window) = &binding.request {
            let deadline = received_at + window.timeout;
            let (outcome, retry_after) = if let Err(delay) = binding.quiesce.endpoint_admission() {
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
                match binding
                    .quiesce
                    .pause_endpoint(payload, metadata, observed_at, Some(deadline))
                {
                    EndpointPauseIntake::Live => (
                        EndpointRequestWindow::run_admitted_until(
                            async {
                                nervix_primitives::select! {
                                    () = lifetime.interrupted() => {},
                                    () = shutdown.cancelled() => {},
                                }
                            },
                            nervix_primitives::declare_timer!(
                                deadline,
                                "Bounds the wait by the operation's deadline",
                                nervix_primitives::time::sleep_until(deadline)
                            ),
                            self.dispatch_acknowledged_endpoint_binding(
                                binding,
                                payload,
                                metadata,
                                observed_at,
                                protocol,
                                handoff,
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
            return EndpointDispatchOutcome::Ack(EndpointRequestReply {
                outcome,
                retry_after,
            });
        }
        let observed_at = actual_utc_now();
        let intake = match binding
            .quiesce
            .pause_endpoint(payload, metadata, observed_at, None)
        {
            EndpointPauseIntake::Live => {
                let _handoff = handoff;
                let payload = BufferedIngestPayload::new(
                    payload,
                    BufferedIngestMetadata::retain(&metadata),
                    observed_at,
                );
                nervix_primitives::select! {
                    biased;
                    () = lifetime.interrupted() => EndpointNoAckIntake::Interrupted,
                    outcome = self.dispatch_endpoint_binding(binding, payload, protocol) => outcome,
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
            EndpointPauseIntake::Refused { retry_after, .. } => {
                EndpointNoAckIntake::Refused { retry_after }
            }
        };
        binding.requests.record(intake.counted());
        EndpointDispatchOutcome::NoAck(intake.admission())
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
    async fn dispatch_acknowledged_endpoint_binding(
        &self,
        binding: &EndpointIngestBinding,
        payload: &[u8],
        metadata: IngestMetadataRow<'_>,
        observed_at: Timestamp,
        protocol: ConnectorKind,
        handoff: TaskTrackerToken,
    ) -> EndpointRequestOutcome {
        let mut collector = IngestRouteCollector::new(
            binding.output_routes.metadata.clone(),
            1,
            binding.metrics.clone(),
            self.inner.data_plane.ingest_group_idle_flush(),
        )
        .held_in(self.executor());
        let (root, completion) = binding.handles.tracked_root();
        let mut root = PayloadRoot::new(root);
        let mut decoding = BatchDecoding::new(
            &binding.codec,
            [BatchPayload::Lent(payload)],
            self.ingest_group_row_bound(),
            binding.decode_rejections.refused_bytes(&binding.ingestor),
        );
        let mut runs = Vec::new();
        let mut refused = None;
        let mut dispatched = Ok(());
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = match decoding.next(self, &mut collector).await {
                Ok(event) => event,
                Err(report) => {
                    binding.unfolding_refused.inc();
                    debug!(
                        domain = binding.domain.as_str(), ingestor = binding.ingestor.as_str(),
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
                        acks: root.next_run(binding.parametrized_senders.is_empty()),
                        messages,
                    });
                }
                DecodeEvent::Ended { .. } => {}
                DecodeEvent::Failed {
                    ran, report, bytes, ..
                } => {
                    let rejection =
                        DecodeRejection::new(&binding.codec, &metadata, &report, observed_at);
                    // The request answers that its codec refused it, so what the ingestor's arms
                    // send of it waits for nothing the request waits for.
                    binding
                        .decode_rejections
                        .consume(
                            self,
                            &binding.domain,
                            &binding.ingestor,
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
                    let dispatch = if runs.is_empty() {
                        Ok(())
                    } else {
                        self.dispatch_ingested_records(IngestGroupDispatch {
                            handles: &binding.handles,
                            collector: &mut collector,
                            domain: &binding.domain,
                            ingestor: &binding.ingestor,
                            timestamp_source: binding.timestamp_source.as_ref(),
                            output_routes: &binding.output_routes,
                            filter_where: binding.filter_where.as_ref(),
                            runs: std::mem::take(&mut runs),
                            ingested_at: observed_at,
                        })
                        .await
                    };
                    let flush = self
                        .flush_ingest_collector(
                            &binding.domain,
                            &binding.ingestor,
                            &binding.parametrized_senders,
                            &mut collector,
                        )
                        .await;
                    if let Err(error) = dispatch.and(flush) {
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
                binding.ingestor.as_str(),
                binding.domain.as_str(),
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
        drop(handoff);
        nervix_primitives::select! {
            biased;
            outcome = await_acknowledgement(completion) => outcome.refused_after(refused),
            () = binding.quiesce.wait_until_intake_stops() => EndpointRequestOutcome::Interrupted,
        }
    }

    /// Decodes and dispatches the body of one unacknowledged request, its messages in groups of
    /// the normal size while the rest of it is decoded.
    ///
    /// A message waits when decoding needs a data-path permit or room for its next piece. The
    /// caller holds the handoff token while this runs, so a graceful stop keeps the routes alive.
    /// A body its codec refuses is consumed as a decode rejection.
    async fn dispatch_endpoint_binding(
        &self,
        binding: &EndpointIngestBinding,
        payload: BufferedIngestPayload,
        protocol: ConnectorKind,
    ) -> EndpointNoAckIntake {
        let _admitted = NodeQuiesceWorkGuard::begin(binding.work.clone());
        // One request's builders are sized for the single payload this binding decodes; a payload
        // that unfolds into several messages grows them.
        let mut collector = IngestRouteCollector::new(
            binding.output_routes.metadata.clone(),
            1,
            binding.metrics.clone(),
            self.inner.data_plane.ingest_group_idle_flush(),
        )
        .held_in(self.executor());
        let metadata = payload.first_metadata_row();
        let mut decoding = BatchDecoding::new(
            &binding.codec,
            [BatchPayload::Lent(payload.payload())],
            self.ingest_group_row_bound(),
            binding.decode_rejections.refused_bytes(&binding.ingestor),
        );
        let mut runs = Vec::new();
        let mut rejected = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = match decoding.next(self, &mut collector).await {
                Ok(event) => event,
                Err(error) => {
                    binding.unfolding_refused.inc();
                    debug!(
                        domain = binding.domain.as_str(),
                        ingestor = binding.ingestor.as_str(),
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
                    let rejection = DecodeRejection::new(
                        &binding.codec,
                        &metadata,
                        &report,
                        payload.observed_at(),
                    );
                    binding
                        .decode_rejections
                        .consume(
                            self,
                            &binding.domain,
                            &binding.ingestor,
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
                    let dispatch_result = if runs.is_empty() {
                        Ok(())
                    } else {
                        self.dispatch_ingested_records(IngestGroupDispatch {
                            handles: &binding.handles,
                            collector: &mut collector,
                            domain: &binding.domain,
                            ingestor: &binding.ingestor,
                            timestamp_source: binding.timestamp_source.as_ref(),
                            output_routes: &binding.output_routes,
                            filter_where: binding.filter_where.as_ref(),
                            runs: std::mem::take(&mut runs),
                            ingested_at: payload.observed_at(),
                        })
                        .await
                    };
                    let flush_result = self
                        .flush_ingest_collector(
                            &binding.domain,
                            &binding.ingestor,
                            &binding.parametrized_senders,
                            &mut collector,
                        )
                        .await;
                    if let Err(error) = dispatch_result.and(flush_result) {
                        let reason = format!("{error:#}");
                        self.inner.events.report_error(format!(
                            "failed to dispatch {protocol} message for ingestor '{}' in domain \
                             '{}': {reason}",
                            binding.ingestor.as_str(),
                            binding.domain.as_str(),
                        ));
                        warn!(
                            domain = binding.domain.as_str(),
                            ingestor = binding.ingestor.as_str(),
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
        assert_eq!(
            EndpointNoAckIntake::NotAdmitted.admission(),
            EndpointAdmission {
                rejected: 1,
                ..EndpointAdmission::default()
            }
        );
        assert_eq!(
            EndpointNoAckIntake::NotAdmitted.counted(),
            EndpointIntakeOutcome::NotAdmitted
        );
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
        let delivered = EndpointDispatchOutcome::NoAck(EndpointNoAckIntake::Dispatched.admission());
        let interrupted =
            EndpointDispatchOutcome::NoAck(EndpointNoAckIntake::Interrupted.admission());
        let response =
            dispatch_endpoint_bindings([delivered, interrupted].map(std::future::ready)).await;
        let EndpointDispatchOutcome::NoAck(admission) = response else {
            panic!("both ingestors take the request without graph acknowledgement");
        };
        assert!(admission.interrupted);
        assert!(!admission.is_accepted());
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
