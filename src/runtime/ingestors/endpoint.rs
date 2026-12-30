//! Request-scoped HTTP and WebSocket ingestors, fed by the node's listeners.
//!
//! Layer: data plane.
//!
//! - **Owns.** Resolving the routes an endpoint ingestor receives requests on, and binding them to
//!   the host's request intake for exactly as long as the ingestor runs.
//! - **Depends on.** The connector ingestor contract, the domain's instantiated endpoint routes, and
//!   the host's endpoint binding table.
//! - **Must not know.** Request admission, the endpoint buffer, rejection with a retry delay, or
//!   dispatch, all of which the host owns; Plexus parsing, registry validation, or placement
//!   computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use async_trait::async_trait;
use error_stack::ResultExt as _;
use nervix_connector::{
    IngestorConnector, IngestorHost, IngestorLoopHost, IngestorLoopServices as _, IngestorResult,
};

use super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError,
    composition::{ComposedUnit, IngestorComposition, NoClient, RequestLoop},
    connector::{IngestorInstance, RuntimeIngestorHost, StartedIngestor, run_request_ingestor},
};

/// The routes one endpoint ingestor receives requests on.
pub(in crate::runtime) struct EndpointIntakePlan {
    runtime: Runtime,
    routes: Vec<HttpRouteKey>,
    mode: EndpointRequestPlan,
}

/// An endpoint intake: the binding between the routes it receives requests on and the
/// host's request intake.
///
/// A request is admitted and dispatched by the host on the request path, so the ingestor reads
/// nothing itself. Starting it binds its routes; closing it, or dropping it when its task ends any
/// other way, ends its intake, so a stopped copy's routes never keep receiving requests through it.
/// The routes stay the ingestor's while it is installed on this node: a stand-in a closed copy
/// leaves admits only into the ingestor's quiesce, until the next copy starts.
pub(in crate::runtime) struct EndpointIntake {
    runtime: Runtime,
    routes: Vec<HttpRouteKey>,
    mode: EndpointRequestPlan,
    /// The ingestor whose intake the routes are bound to, while they are bound.
    bound: Option<EndpointBinding<EndpointIngestBinding>>,
}

macro_rules! endpoint_entity {
    ($name:ident, $connector:ident, $entity:ident) => {
        pub(in crate::runtime) struct $name(EndpointIntake);
        impl nervix_connector::ConnectorDeclarations for $name {
            const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
                nervix_models::defined_names(nervix_models::ConnectorKind::$connector);
        }
        #[async_trait]
        impl IngestorConnector for $name {
            const KIND: nervix_models::IngestorEntityKind =
                nervix_models::IngestorEntityKind::$connector(nervix_models::$entity::Endpoint);
            type Plan = EndpointIntakePlan;
            fn open(
                plan: Self::Plan,
                _host: &nervix_connector::IngestorHost,
                _instance_index: u64,
            ) -> impl Future<Output = IngestorResult<Self>> + Send {
                async move {
                    Ok(Self(EndpointIntake {
                        runtime: plan.runtime,
                        routes: plan.routes,
                        mode: plan.mode,
                        bound: None,
                    }))
                }
            }
            async fn close(&mut self) -> IngestorResult<()> {
                self.0.close();
                Ok(())
            }
        }
        impl IngestorInstance for $name {
            fn start(
                mut self: Box<Self>,
                host: RuntimeIngestorHost,
                shutdown: watch::Receiver<bool>,
            ) -> StartedIngestor {
                let endpoint = self.0.bind(host.request_intake(&self.0.mode));
                host.mark_ready();
                StartedIngestor {
                    run: Box::pin(run_request_ingestor(
                        *self,
                        IngestorLoopHost::new(host),
                        shutdown,
                    )),
                    endpoint_intake: Some(endpoint),
                }
            }
        }
    };
}
endpoint_entity!(HttpEndpointIngestor, Http, HttpIngestorEntity);
endpoint_entity!(
    WebsocketsEndpointIngestor,
    Websockets,
    WebsocketsIngestorEntity
);
const _: () = assert!(matches!(
    HttpEndpointIngestor::KIND,
    nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint)
));
const _: () = assert!(matches!(
    WebsocketsEndpointIngestor::KIND,
    nervix_models::IngestorEntityKind::Websockets(
        nervix_models::WebsocketsIngestorEntity::Endpoint
    )
));

impl EndpointIntake {
    /// Binds every route to `intake`, so the requests arriving on it enter the host.
    fn bind(&mut self, intake: EndpointIngestBinding) -> EndpointBinding<EndpointIngestBinding> {
        let context = &intake
            .graph
            .as_ref()
            .assured("a starting endpoint ingestor binds the intake of its graph")
            .intake
            .context;
        let identity = DomainNodeRef::node_in(
            context.domain.clone(),
            ModelKind::Ingestor,
            context.ingestor.clone(),
        );
        let replies = intake.request.replies();
        let binding =
            self.runtime
                .inner
                .endpoint_intake_routes
                .bind(identity, intake, replies, &self.routes);
        self.bound = Some(binding.clone());
        binding
    }

    /// Ends the intake as this copy of the ingestor closes, for the next copy to go on with.
    fn close(&mut self) {
        if let Some(binding) = self.bound.take() {
            self.runtime.close_endpoint_intake(&binding);
        }
    }
}

/// A copy that goes without closing was cut off by the node's termination. No next copy follows it
/// here, so its seats end with it, and so does whatever still depends on its intake.
impl Drop for EndpointIntake {
    fn drop(&mut self) {
        if let Some(binding) = self.bound.take() {
            self.runtime.inner.endpoint_intake_routes.unbind(&binding);
            binding.interrupt();
        }
    }
}

impl EndpointIntakeStartPlan {
    /// Resolves the routes the endpoint publishes, which its ingestor binds when the host starts it.
    fn intake_plan(
        self,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<EndpointIntakePlan, IngestorStartError> {
        let ComposedUnit {
            runtime, ingestor, ..
        } = *unit;
        let EndpointIntakeStartPlan { endpoint, mode } = self;
        let route = {
            let Some(execution) = runtime.inner.executions.get(&ingestor.domain) else {
                return Err(Report::new(
                    IngestorStartError::DomainExecutionUnavailable {
                        domain: ingestor.domain.clone(),
                        ingestor: ingestor.name.clone(),
                    },
                ));
            };
            execution.endpoint_routes.get(&endpoint).cloned()
        };
        let Some(route) = route else {
            return Err(ingestor.connector_start_failure(
                IngestorConnectorStartError::EndpointNotInstantiated { endpoint },
            ));
        };
        if let EndpointRequestPlan::Ack { retry_after, .. } = &mode
            && route.kind.endpoint_type() == EndpointType::Websockets
        {
            let Some(installed) = route.kind.signaling_protocol() else {
                return Err(ingestor.connector_start_failure(
                    IngestorConnectorStartError::EndpointAcknowledgementProtocolMissing {
                        endpoint,
                    },
                ));
            };
            for outcome in EndpointRequestOutcome::replies() {
                let reply = EndpointRequestReply {
                    outcome,
                    retry_after: *retry_after,
                };
                installed
                    .compiled()
                    .encode_acknowledgement(reply.value())
                    .change_context_lazy(|| {
                        IngestorConnectorStartError::EndpointAcknowledgementEncoding {
                            endpoint: endpoint.clone(),
                        }
                    })
                    .change_context_lazy(|| ingestor.initialize_failure())?;
            }
        }
        let routes = route
            .hostnames
            .iter()
            .map(|host| HttpRouteKey {
                host: host.clone(),
                path: route.path.clone(),
            })
            .collect();
        Ok(EndpointIntakePlan {
            runtime: runtime.clone(),
            routes,
            mode,
        })
    }
}

macro_rules! endpoint_composition {
    ($plan:ident, $connector:ident) => {
        impl IngestorComposition for $plan {
            type Connector = $connector;
            type Loop = RequestLoop;
            type Client = NoClient;

            async fn connector_plan(
                self,
                unit: &ComposedUnit<'_>,
                _client: NoClient,
                _host: &IngestorHost,
            ) -> error_stack::Result<EndpointIntakePlan, IngestorStartError> {
                self.0.intake_plan(unit)
            }
        }
    };
}
endpoint_composition!(HttpEndpointIngestorStartPlan, HttpEndpointIngestor);
endpoint_composition!(
    WebsocketsEndpointIngestorStartPlan,
    WebsocketsEndpointIngestor
);

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(super) mod tests {
    use std::collections::BTreeMap;

    use futures_util::FutureExt as _;
    use nervix_connector::{IngestMetadataRow, NoIngestHeaders};
    use nervix_execution::CpuSemaphore;
    use nervix_models::{
        ClusterNodeName, ClusterSchedule, CodecJaqFormat, CodecJaqTransformations, CodecName,
        CodecWireFormat, CreateCodec, CreateEndpoint, CreateJsonWireSchema, CreateRelay,
        CreateSchema, CreateSignalingProtocol, CreateVhost, DomainConfig, DomainPace, DomainState,
        DomainStatus, EndpointIngestMode, EndpointName, HttpEndpointIngestor, JsonType,
        ParseAsType, ProcessorOutputs, RelayName, RelayParametrization, RouteParametrization,
        SchemaField, SchemaName, SignalingProtocolName, SignalingProtocolOnConnect,
        SignalingWireFormat, VhostName, WireSchemaField, WireSchemaName,
    };
    use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};
    use nonzero_ext::nonzero;

    use super::*;
    use crate::{
        metrics::{EndpointIntakeOutcome, IngestorEndpointMetrics},
        runtime::{
            endpoint::{EndpointAdmission, EndpointDispatchOutcome},
            endpoint_acknowledgement::{EndpointAdmissionRefusal, EndpointInputRefusal},
            endpoint_route_table::{EndpointIntakeLease, SeatAdmission},
        },
    };

    /// The intake a request goes through at the first ingestor's seat on `route`, or `None` once
    /// that ingestor takes none there.
    fn bound_intake(
        route: &ResolvedEndpointRoute,
    ) -> Option<EndpointIntakeLease<EndpointIngestBinding>> {
        match route.seats()[0].lease(route.endpoint_type()) {
            SeatAdmission::Through(lease) => Some(lease),
            SeatAdmission::Reseated | SeatAdmission::Ended => None,
        }
    }

    /// Whether a running copy of the first ingestor on `route` takes the requests at its seat.
    fn a_copy_takes_requests(route: &ResolvedEndpointRoute) -> bool {
        bound_intake(route).is_some_and(|lease| lease.intake().graph.is_some())
    }

    /// The request children the fixture's node registered for its endpoint ingestor `ingestor`.
    fn endpoint_requests(
        runtime: &Runtime,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> IngestorEndpointMetrics {
        runtime
            .inner
            .metrics
            .register_ingestor_reads(
                domain,
                ingestor,
                Unit::SINGLE,
                None,
                nervix_models::IngestorEntityKind::Http(
                    nervix_models::HttpIngestorEntity::Endpoint,
                ),
            )
            .endpoint_requests()
            .assured("an endpoint ingestor's unit registers its request children")
    }

    /// How many requests an endpoint ingestor counted under each outcome.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct Counted {
        accepted: u64,
        busy: u64,
        refused: u64,
        not_admitted: u64,
        decode_rejected: u64,
        processing_failed: u64,
    }

    impl Counted {
        fn of(requests: &IngestorEndpointMetrics) -> Self {
            Self {
                accepted: requests.total(EndpointIntakeOutcome::Accepted),
                busy: requests.total(EndpointIntakeOutcome::Busy),
                refused: requests.total(EndpointIntakeOutcome::Refused),
                not_admitted: requests.total(EndpointIntakeOutcome::NotAdmitted),
                decode_rejected: requests.total(EndpointIntakeOutcome::DecodeRejected),
                processing_failed: requests.total(EndpointIntakeOutcome::ProcessingFailed),
            }
        }
    }

    /// The JSON codec of the fixture's `event_wire` wire schema.
    pub(in crate::runtime::ingestors) fn event_wire_format() -> CodecWireFormat {
        CodecWireFormat::Json {
            wire_schema: named::<WireSchemaName>("event_wire"),
        }
    }

    /// The quiesce that refuses requests while an ingestor is quiesced, naming a one-second retry.
    pub(super) fn reject_quiesce() -> IngestQuiesceMode {
        IngestQuiesceMode::Reject {
            retry_after: "1s".to_string(),
        }
    }

    /// A running domain whose one endpoint ingestor reads `/events` on `edge.example.com` through
    /// its `event_wire` JSON wire schema.
    async fn runtime_with_endpoint_ingestor(
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> Runtime {
        start_endpoint_ingestor(Runtime::default(), domain, ingestor, event_wire_format()).await
    }

    /// One endpoint ingestor a fixture starts: its name, its mode and its quiesce.
    pub(super) struct EndpointIngestorFixture<'a> {
        pub(super) name: &'a IngestorName,
        pub(super) mode: EndpointIngestMode,
        pub(super) quiesce: IngestQuiesceMode,
    }

    /// Starts, on `runtime`, a running domain whose one endpoint ingestor reads `/events` on
    /// `edge.example.com` through a codec of `wire_format`.
    pub(in crate::runtime::ingestors) async fn start_endpoint_ingestor(
        runtime: Runtime,
        domain: &DomainName,
        ingestor: &IngestorName,
        wire_format: CodecWireFormat,
    ) -> Runtime {
        start_endpoint_ingestors(
            runtime,
            domain,
            EndpointType::Http,
            &[EndpointIngestorFixture {
                name: ingestor,
                mode: EndpointIngestMode::NoAck,
                quiesce: IngestQuiesceMode::EndpointBuffer {
                    max_size: "1MiB".to_string(),
                    response: nervix_models::EndpointPauseResponse::Immediate,
                },
            }],
            wire_format,
        )
        .await
    }

    /// The fixture's unpaced domain `domain` in `status`, as the committed state carries it.
    pub(super) fn fixture_domain(
        domain: &DomainName,
        status: DomainStatus,
    ) -> BTreeMap<DomainName, DomainState> {
        BTreeMap::from([(
            domain.clone(),
            DomainState {
                labels: nervix_models::EntityLabels::default(),
                id: domain.clone(),
                config: DomainConfig {
                    pace: DomainPace::Unpaced,
                },
                status,
                start_version: 0,
                last_start: nervix_models::DomainStartPoint::Resume,
                clock: None,
                stop: None,
            },
        )])
    }

    /// Pauses the fixture's running domain as applying a statement's pause does: the domain's
    /// clock publishes the pause, and then every ingestor's quiesce engages.
    pub(super) fn pause_fixture_domain(runtime: &Runtime, domain: &DomainName) {
        runtime.sync_domains(&fixture_domain(domain, DomainStatus::Paused));
        runtime.engage_domain_ingestor_quiesce(domain);
    }

    /// The relay rows the fixture's `events` relay delivers to a new subscription of `runtime`.
    pub(super) async fn subscribe_to_fixture_events(
        runtime: &Runtime,
        domain: &DomainName,
    ) -> RelaySubscriptionReceiver<RelayRecordBatch> {
        let subscriber = RelaySubscriptionDefinition::new(
            Arc::new(compile_schema(&CreateSchema {
                labels: Default::default(),
                name: named("event"),
                fields: vec![SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            ResolvedParametrization::unparametrized(),
        );
        runtime
            .subscribe_stream(domain, &named("events"), &subscriber)
            .await
            .expect("the relay accepts its subscriber")
    }

    /// The `user_id`s of the next `count` rows `delivered` receives, in the order it receives
    /// them, each batch within ten seconds. A batch can carry several of them.
    pub(super) async fn next_user_ids(
        delivered: &mut RelaySubscriptionReceiver<RelayRecordBatch>,
        count: usize,
        what: &str,
    ) -> Vec<i64> {
        let mut user_ids = Vec::with_capacity(count);
        while user_ids.len() < count {
            let rows = nervix_primitives::time::timeout(Duration::from_secs(10), delivered.recv())
                .await
                .unwrap_or_else(|_| panic!("{what} reach the relay within ten seconds"))
                .expect("the subscription remains open");
            for row in 0..rows.record_batch().num_rows() {
                match rows
                    .batch
                    .value(row, "user_id")
                    .expect("the relay has the user_id field")
                {
                    Some(RuntimeValue::I64(user_id)) => user_ids.push(user_id),
                    other => panic!("the relay row carries an I64 user_id, not {other:?}"),
                }
            }
        }
        user_ids
    }

    /// Starts, on `runtime`, a running domain whose endpoint ingestors `ingestors` all read `/events`
    /// on `edge.example.com`, an endpoint of `endpoint_type`, through one codec of `wire_format`, in
    /// the order given.
    pub(super) async fn start_endpoint_ingestors(
        runtime: Runtime,
        domain: &DomainName,
        endpoint_type: EndpointType,
        ingestors: &[EndpointIngestorFixture<'_>],
        wire_format: CodecWireFormat,
    ) -> Runtime {
        runtime.sync_domains(&fixture_domain(domain, DomainStatus::Running));
        apply_endpoint_ingestors(&runtime, domain, endpoint_type, ingestors, wire_format).await;
        runtime
    }

    /// Applies to `runtime` the schedule in which the fixture's domain declares exactly
    /// `ingestors`, as [`start_endpoint_ingestors`] describes them, and starts those that run on no
    /// copy yet. An ingestor the domain runs and the schedule leaves out is dropped.
    pub(super) async fn apply_endpoint_ingestors(
        runtime: &Runtime,
        domain: &DomainName,
        endpoint_type: EndpointType,
        ingestors: &[EndpointIngestorFixture<'_>],
        wire_format: CodecWireFormat,
    ) {
        let local_node = fixture_node();
        let schedule =
            endpoint_ingestor_schedule(domain, endpoint_type, ingestors, wire_format, &local_node);
        runtime
            .apply_cluster_schedule(&local_node, &ClusterSchedule::from_iter([schedule]))
            .await
            .expect("the endpoint ingestors' schedule applies");
    }

    /// The node a fixture's runtime stands for.
    pub(super) fn fixture_node() -> ClusterNodeName {
        ClusterNodeName::parse("node-1").expect("valid name")
    }

    /// The schedule in which the fixture's domain declares exactly `ingestors`, as
    /// [`start_endpoint_ingestors`] describes them, and `node` runs each of them.
    pub(super) fn endpoint_ingestor_schedule(
        domain: &DomainName,
        endpoint_type: EndpointType,
        ingestors: &[EndpointIngestorFixture<'_>],
        wire_format: CodecWireFormat,
        node: &ClusterNodeName,
    ) -> ScheduledDomain {
        let schema = named::<SchemaName>("event");
        let wire_schema = named::<WireSchemaName>("event_wire");
        let codec = named::<CodecName>("event_json");
        let relay = named::<RelayName>("events");
        let vhost = named::<VhostName>("edge");
        let endpoint = named::<EndpointName>("event_ingress");
        let handshake = named::<SignalingProtocolName>("handshake");
        let mut models = vec![
            scheduled_model(Model::Schema(CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: vec![SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            scheduled_model(Model::WireJsonSchema(CreateJsonWireSchema {
                labels: Default::default(),
                name: wire_schema,
                strictness: Default::default(),
                fields: vec![WireSchemaField {
                    name: named("user_id"),
                    ty: JsonType::Integer,
                    optional: false,
                }],
            })),
            scheduled_model(Model::Codec(CreateCodec {
                labels: Default::default(),
                name: codec.clone(),
                wire_format,
                schema: schema.clone(),
                encoding_rules: Vec::new(),
            })),
            scheduled_model(Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: relay.clone(),
                schema,
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
            scheduled_model(Model::Vhost(CreateVhost {
                labels: Default::default(),
                name: vhost.clone(),
                hostnames: vec!["edge.example.com".to_string()],
                tls: None,
            })),
            scheduled_model(Model::Endpoint(CreateEndpoint {
                labels: Default::default(),
                name: endpoint.clone(),
                on_vhost: vhost,
                path: "/events".to_string(),
                kind: match endpoint_type {
                    EndpointType::Http => nervix_models::EndpointKind::Http,
                    EndpointType::Websockets => nervix_models::EndpointKind::Websockets {
                        signaling_protocol: Some(handshake.clone()),
                    },
                    EndpointType::Prometheus => nervix_models::EndpointKind::Prometheus,
                },
            })),
        ];
        if let EndpointType::Websockets = endpoint_type {
            // An acknowledged ingestor answers a frame in the endpoint's signaling format.
            models.push(scheduled_model(Model::SignalingProtocol(
                CreateSignalingProtocol {
                    labels: Default::default(),
                    name: handshake,
                    format: SignalingWireFormat::Json,
                    on_connect: SignalingProtocolOnConnect {
                        accept_data: true,
                        steps: Vec::new(),
                        fail_matchers: Vec::new(),
                        timeout: "1s".to_string(),
                    },
                },
            )));
        }
        for fixture in ingestors {
            let source = match endpoint_type {
                EndpointType::Http => IngestorEntity::from(HttpEndpointIngestor {
                    endpoint: endpoint.clone(),
                    mode: fixture.mode.clone(),
                    quiesce: fixture.quiesce.clone(),
                }),
                EndpointType::Websockets => {
                    IngestorEntity::from(nervix_models::WebsocketsEndpointIngestor {
                        endpoint: endpoint.clone(),
                        mode: fixture.mode.clone(),
                        quiesce: fixture.quiesce.clone(),
                    })
                }
                EndpointType::Prometheus => panic!("a Prometheus endpoint has no ingestor"),
            };
            let ingestor = scheduled_model(Model::Ingestor(CreateIngestor {
                labels: Default::default(),
                memory_request: None,
                name: fixture.name.clone(),
                output_routes: with_inherit_all(ProcessorOutputs::single(relay.clone()))
                    .with_flush_policy(FlushPolicy::Immediate)
                    .with_parametrization(RouteParametrization::Unparametrized),
                input: nervix_models::IngestorInput::Transport(
                    nervix_models::TransportIngestorInput {
                        source,
                        codec: codec.clone(),
                    },
                ),
                timestamp_source: None,
                error_arms: nervix_models::ErrorArms::NONE,
                filter_where: None,
            }));
            models.push(ingestor.placed_on(Some(node.clone()), vec![node.clone()]));
        }
        ScheduledDomain::new(domain.clone(), models, Vec::new())
    }

    #[nervix_primitives::test]
    async fn endpoint_requests_reuse_bound_routes() {
        struct RouteReferences {
            routes: Arc<BoundIngestorRoutes>,
            observed: AtomicUsize,
        }

        impl nervix_connector::IngestMessageHeaders for RouteReferences {
            fn visit(&self, _visit: &mut dyn FnMut(&str, &str)) {
                self.observed
                    .store(Arc::strong_count(&self.routes), Ordering::Relaxed);
            }
        }

        let domain = domain("endpoint_reuse");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");
        let routes = bound_intake(&route)
            .assured("the fixture starts its endpoint ingestor")
            .intake()
            .graph
            .as_ref()
            .assured("the fixture's running ingestor has its graph")
            .intake
            .context
            .output_routes
            .clone();
        let probe = RouteReferences {
            routes,
            observed: AtomicUsize::new(0),
        };
        let references = Arc::strong_count(&probe.routes);
        for _ in 0..4 {
            let outcome = route
                .dispatch(
                    &runtime,
                    br#"{"user_id":7}"#,
                    IngestMetadataRow::headers(&probe, &nervix_connector::NoIngestMetadata(0)),
                    &CancellationToken::new(),
                )
                .await;
            assert!(outcome.is_accepted());
            assert_eq!(
                probe.observed.load(Ordering::Relaxed),
                references,
                "request routing must borrow the prepared routes without cloning the intake"
            );
        }
        runtime.shutdown().await;
    }

    #[cfg(feature = "benchmarks")]
    #[nervix_primitives::test]
    #[ignore = "same-host routing and allocation measurement"]
    async fn endpoint_routing_cost() {
        let domain = domain("endpoint_cost");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let allocated = tikv_jemalloc_ctl::thread::allocatedp::read()
            .assured("the server test allocator uses jemalloc");
        let allocated_bytes = || {
            // SAFETY: The test future is driven by the test thread that opened the counter.
            // This reads it during the test, before thread cleanup.
            unsafe { allocated.get() }
        };
        for sample in 0..5 {
            let before = allocated_bytes();
            let started = nervix_primitives::time::Instant::now();
            for _ in 0..10_000 {
                nervix_primitives::task::consume_budget().await;
                let route = runtime
                    .resolve_endpoint("edge.example.com", "/events")
                    .into_route()
                    .assured("the benchmark route remains installed");
                std::hint::black_box(route.endpoint_type());
                std::hint::black_box(route.refusal());
            }
            println!(
                "endpoint-routing sample={sample} ns_per_request={} allocated_bytes_per_request={}",
                started.elapsed().as_nanos() / 10_000,
                allocated_bytes()
                    .checked_sub(before)
                    .assured("the sample allocation counter does not wrap")
                    / 10_000
            );
        }
        let retained = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the benchmark route remains installed");
        for sample in 0..5 {
            let before = allocated_bytes();
            let started = nervix_primitives::time::Instant::now();
            for _ in 0..10_000 {
                nervix_primitives::task::consume_budget().await;
                std::hint::black_box(retained.refusal());
            }
            println!(
                "endpoint-retained sample={sample} ns_per_frame={} allocated_bytes_per_frame={}",
                started.elapsed().as_nanos() / 10_000,
                allocated_bytes()
                    .checked_sub(before)
                    .assured("the sample allocation counter does not wrap")
                    / 10_000
            );
        }
        runtime.shutdown().await;
    }

    /// A body its codec refuses is accepted and consumed as a decode rejection, which the
    /// ingestor's `` reports with the codec's whole chain, counts and describes.
    #[nervix_primitives::test]
    async fn a_body_its_codec_refuses_is_consumed_as_a_decode_rejection() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let mut events = runtime.events().subscribe();

        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");
        let outcome = route
            .dispatch(
                &runtime,
                br#"{"user_id":"seven"}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &CancellationToken::new(),
            )
            .await;

        assert!(outcome.is_accepted());
        let RuntimeEvent::Error(message) = events
            .recv()
            .await
            .expect("the refused body is reported to the node's observers");
        let described = runtime
            .describe_local_ingestor(
                &domain,
                &ingestor,
                nervix_models::Unit::SINGLE,
                nervix_models::IngestorEntityKind::Http(
                    nervix_models::HttpIngestorEntity::Endpoint,
                ),
            )
            .expect("the fixture's ingestor describes itself");
        let rejection = described
            .last_decode_rejection
            .assured("the refused body is the ingestor's last decode rejection");
        assert_eq!(
            message.message,
            format!(
                "ingestor 'event_ingestor' message error in domain 'default': decode rejection \
                 {rejection}"
            )
        );
        assert_eq!(
            message.error,
            Some(nervix_models::ReportedError {
                class: MessageErrorClass::CODEC,
                node: NodeRef::new(ModelKind::Ingestor, ingestor.clone()),
            })
        );
        assert!(
            rejection.to_string().ends_with(
                ": codec 'event_json' refused the payload: codec 'event_json' failed to parse \
                 field 'user_id': expected Integer, found a JSON string"
            ),
            "the rejection renders the codec's whole chain: {rejection}"
        );
        assert_eq!(described.decode_rejections_total, 1);
        runtime.shutdown().await;
    }

    /// The header values of a request that are not UTF-8 count on the counter the route's bound
    /// ingestor resolved when it started, and a request with none counts nothing.
    #[nervix_primitives::test]
    async fn undecodable_header_values_count_on_the_bound_ingestor() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");
        let dispatcher = runtime.inner.remote_dispatcher.load();
        let dropped = runtime.inner.metrics.ingestor_header_values_dropped(
            &domain,
            &ingestor,
            Unit::SINGLE,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
        );

        route.count_dropped_header_values(0);
        assert_eq!(dropped.get(), 0);
        route.count_dropped_header_values(2);
        assert_eq!(dropped.get(), 2);
        route.count_dropped_header_values(1);
        assert_eq!(dropped.get(), 3);
        runtime.shutdown().await;
    }

    #[nervix_primitives::test]
    async fn a_running_ingestor_refuses_a_second_start() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let plan = runtime
            .inner
            .executions
            .get(&domain)
            .expect("the running domain has an execution")
            .revision
            .entrypoints
            .ingestor(&ingestor, Unit::SINGLE)
            .cloned()
            .expect("the execution plans the endpoint ingestor");

        let report = runtime
            .start_ingestor(&plan)
            .await
            .expect_err("the ingestor already runs on this node");

        assert!(matches!(
            report.current_context(),
            IngestorStartError::AlreadyRunning { .. }
        ));
        assert_eq!(
            format!("{report:#}"),
            "ingestor 'event_ingestor' in domain 'default' is already running"
        );
        runtime.shutdown().await;
    }

    #[nervix_primitives::test]
    async fn an_endpoint_ingestor_has_its_routes_until_it_is_dropped() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("a running endpoint ingestor publishes its route");
        let runtime_key =
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());

        // The routes are bound before the start returns, so a request that arrives right after it
        // is admitted, and the ingestor counts as ready at once.
        let bound = route
            .seats()
            .iter()
            .map(|seat| seat.identity().clone())
            .collect::<Vec<_>>();
        assert_eq!(bound, vec![runtime_key]);
        let describe = runtime
            .describe_local_ingestor(
                &domain,
                &ingestor,
                nervix_models::Unit::SINGLE,
                nervix_models::IngestorEntityKind::Http(
                    nervix_models::HttpIngestorEntity::Endpoint,
                ),
            )
            .expect("describe should represent the running ingestor");
        assert!(describe.running);
        assert!(describe.ready);
        let outcome = route
            .dispatch(
                &runtime,
                br#"{"user_id":7}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &CancellationToken::new(),
            )
            .await;
        assert!(outcome.is_accepted());
        assert!(a_copy_takes_requests(&route));

        // A stopped copy leaves the routes to its ingestor, whose quiesce takes a request for the
        // next copy.
        runtime
            .stop_ingestor(&domain, &ingestor)
            .await
            .expect("the running endpoint ingestor stops");
        assert!(!a_copy_takes_requests(&route));
        assert_eq!(route.refusal(), None);

        apply_endpoint_ingestors(
            &runtime,
            &domain,
            EndpointType::Http,
            &[],
            event_wire_format(),
        )
        .await;
        let current = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the endpoint keeps its route without the dropped ingestor");
        assert!(current.seats().is_empty());
        assert!(bound_intake(&route).is_none());
        assert_eq!(
            route.refusal(),
            Some(EndpointDispatchOutcome::NoAck(EndpointAdmission::default())),
            "a retained route refuses a request its only intake can no longer take"
        );
        let outcome = route
            .dispatch(
                &runtime,
                br#"{"user_id":8}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &CancellationToken::new(),
            )
            .await;
        assert!(!outcome.is_accepted());
    }

    /// A JSON codec whose `ON INGESTION` transformation passes each payload through, so every
    /// payload is unfolded behind the node's data-path semaphore.
    pub(in crate::runtime::ingestors) fn unfolding_wire_format() -> CodecWireFormat {
        CodecWireFormat::JaqNative {
            format: CodecJaqFormat::Json,
            transformations: CodecJaqTransformations {
                on_ingestion: Some(".".to_string()),
                on_emitting: None,
                on_emitting_batch: None,
            },
        }
    }

    #[nervix_primitives::test]
    async fn stopping_an_endpoint_ingestor_finishes_its_admitted_request() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let executor = single_worker_executor();
        let runtime = Runtime::with_executor(executor.clone());
        attach_loopback_cluster(
            &runtime,
            &ClusterNodeName::parse("node-1").expect("valid node name"),
        )
        .await;
        let runtime =
            start_endpoint_ingestor(runtime, &domain, &ingestor, unfolding_wire_format()).await;
        let subscriber = RelaySubscriptionDefinition::new(
            Arc::new(compile_schema(&CreateSchema {
                labels: Default::default(),
                name: named("event"),
                fields: vec![SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            ResolvedParametrization::unparametrized(),
        );
        let mut delivered = runtime
            .subscribe_stream(&domain, &named("events"), &subscriber)
            .await
            .expect("the relay accepts its subscriber");
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .expect("the endpoint is installed");
        let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
        let cancellation = CancellationToken::new();
        let mut request = std::pin::pin!(route.dispatch(
            &runtime,
            br#"{"user_id":7}"#,
            IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0)),
            &cancellation,
        ));
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(futures_util::poll!(request.as_mut()).is_pending());
                if executor
                    .snapshot()
                    .semaphore(CpuSemaphore::DataPath)
                    .waiting
                    > 1
                {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the request borrows the intake and queues behind the fixture's job");

        let stop = {
            let runtime = runtime.clone();
            let domain = domain.clone();
            nervix_primitives::task::spawn(async move {
                runtime
                    .stop_ingestor_unit(&domain, &ingestor, Unit::SINGLE, RouteStop::Finish)
                    .await
                    .expect("the ingestor stops");
            })
        };
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            while a_copy_takes_requests(&route) {
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the stopping copy takes no further request");
        let premature_reply = request.as_mut().now_or_never();
        filled.release().await;
        assert!(
            premature_reply.is_none(),
            "the admitted request must keep its place after admission closes: {premature_reply:?}"
        );
        assert!(request.await.is_accepted());
        stop.await.expect("the stop finishes after handoff");
        let row = nervix_primitives::time::timeout(Duration::from_secs(10), delivered.recv())
            .await
            .expect("the admitted request reaches the relay")
            .expect("the subscription remains open");
        assert_eq!(
            row.batch
                .value(0, "user_id")
                .expect("the relay has the user_id field"),
            Some(RuntimeValue::I64(7))
        );
        runtime.shutdown().await;
    }

    /// A statement that pauses the domain publishes the pause in the domain's clock before it
    /// engages the ingestors' quiesce. A request the ingestor let in just before then takes its
    /// ingestion time once its body is decoded, after the clock already shows the pause. The pause
    /// holds new intake through the quiesce and lets work admitted before it run on, so the request
    /// is answered as accepted and its row reaches the relay while the domain is paused.
    #[nervix_primitives::test]
    async fn a_request_admitted_before_a_pause_reaches_its_relay_while_the_domain_is_paused() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let executor = single_worker_executor();
        let runtime = Runtime::with_executor(executor.clone());
        attach_loopback_cluster(
            &runtime,
            &ClusterNodeName::parse("node-1").expect("valid node name"),
        )
        .await;
        let runtime =
            start_endpoint_ingestor(runtime, &domain, &ingestor, unfolding_wire_format()).await;
        let mut delivered = subscribe_to_fixture_events(&runtime, &domain).await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .expect("the endpoint is installed");
        // The request is admitted and then waits for a data-path permit to decode its body, before
        // it takes its ingestion time.
        let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
        let cancellation = CancellationToken::new();
        let mut request = std::pin::pin!(route.dispatch(
            &runtime,
            br#"{"user_id":7}"#,
            IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0)),
            &cancellation,
        ));
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(futures_util::poll!(request.as_mut()).is_pending());
                if executor
                    .snapshot()
                    .semaphore(CpuSemaphore::DataPath)
                    .waiting
                    > 1
                {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the request is admitted and queues behind the fixture's job");

        pause_fixture_domain(&runtime, &domain);
        filled.release().await;
        assert!(
            request.await.is_accepted(),
            "the request admitted before the pause is accepted"
        );
        assert_eq!(
            next_user_ids(&mut delivered, 1, "the request admitted before the pause").await,
            vec![7]
        );
        runtime.shutdown().await;
    }

    /// A statement that pauses the domain can rebuild it, which stops the endpoint's ingestor; the
    /// ingestor runs again only once the domain does. Its quiesce stays engaged across that stop,
    /// and a request that reaches the endpoint meanwhile follows the ingestor's `ON QUIESCE` mode,
    /// whichever copy of the ingestor its route led to: this one's `BUFFER` keeps it and answers it
    /// as accepted. That holds for a request whose route was resolved while the stopped copy still
    /// ran, as one still uploading its body at the stop does, and for one that arrives after the
    /// stop. The ingestor's next copy delivers both.
    #[nervix_primitives::test]
    async fn requests_reaching_an_ingestor_stopped_inside_its_quiesce_are_kept_for_its_next_copy() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = Runtime::default();
        attach_loopback_cluster(
            &runtime,
            &ClusterNodeName::parse("node-1").expect("valid node name"),
        )
        .await;
        let runtime =
            start_endpoint_ingestor(runtime, &domain, &ingestor, event_wire_format()).await;
        let mut delivered = subscribe_to_fixture_events(&runtime, &domain).await;
        let uploading = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .expect("the endpoint is installed");

        pause_fixture_domain(&runtime, &domain);
        runtime
            .stop_ingestor_unit(&domain, &ingestor, Unit::SINGLE, RouteStop::Finish)
            .await
            .expect("the paused domain's rebuild stops the ingestor");
        let cancellation = CancellationToken::new();
        let metadata =
            IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0));
        assert!(
            uploading
                .dispatch(&runtime, br#"{"user_id":1}"#, metadata, &cancellation)
                .await
                .is_accepted(),
            "a request routed to the copy that stopped inside its quiesce is kept by that quiesce"
        );
        let arriving = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .expect("the endpoint keeps its route while its ingestor is stopped in its quiesce");
        assert_eq!(
            arriving.refusal(),
            None,
            "the quiesce's BUFFER takes a request that arrives while the ingestor is stopped"
        );
        assert!(
            arriving
                .dispatch(&runtime, br#"{"user_id":2}"#, metadata, &cancellation)
                .await
                .is_accepted(),
            "a request that arrives while the ingestor is stopped is kept by its quiesce"
        );

        // The domain runs again: the ingestor's next copy starts, and then the pause ends.
        runtime.sync_domains(&fixture_domain(&domain, DomainStatus::Running));
        runtime
            .start_missing_domain_ingestors(&domain)
            .await
            .expect("the ingestor's next copy starts");
        runtime.release_domain_ingestor_quiesce(&domain);
        let mut users = next_user_ids(&mut delivered, 2, "the kept requests").await;
        users.sort_unstable();
        assert_eq!(
            users,
            vec![1, 2],
            "the next copy delivers each kept request"
        );
        runtime.shutdown().await;
    }

    /// A request can wait for its ingestor's pause to end, with no limit of its own, before it is
    /// answered. A statement that drops the ingestor inside the pause leaves it nothing to wait
    /// for, so it is refused at once.
    #[nervix_primitives::test]
    async fn a_request_waiting_out_a_pause_is_refused_once_its_ingestor_is_dropped() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = Runtime::default();
        attach_loopback_cluster(
            &runtime,
            &ClusterNodeName::parse("node-1").expect("valid node name"),
        )
        .await;
        let runtime = start_endpoint_ingestors(
            runtime,
            &domain,
            EndpointType::Http,
            &[EndpointIngestorFixture {
                name: &ingestor,
                mode: EndpointIngestMode::NoAck,
                quiesce: IngestQuiesceMode::EndpointBuffer {
                    max_size: "1MiB".to_string(),
                    response: nervix_models::EndpointPauseResponse::AfterResume,
                },
            }],
            event_wire_format(),
        )
        .await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .expect("the endpoint is installed");

        pause_fixture_domain(&runtime, &domain);
        {
            let cancellation = CancellationToken::new();
            let mut waiting = std::pin::pin!(route.dispatch(
                &runtime,
                br#"{"user_id":1}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &cancellation,
            ));
            assert_eq!(
                futures_util::poll!(waiting.as_mut()),
                std::task::Poll::Pending,
                "the request waits for the pause to end"
            );
            apply_endpoint_ingestors(
                &runtime,
                &domain,
                EndpointType::Http,
                &[],
                event_wire_format(),
            )
            .await;
            let refused = nervix_primitives::time::timeout(Duration::from_secs(10), waiting)
                .await
                .expect("the request's wait ends with its ingestor");
            assert!(!refused.is_accepted());
        }
        runtime.shutdown().await;
    }

    /// A body can still be arriving when one statement has its ingestor answer no request any more
    /// and another one pauses it. The request was let in by a copy that answers, so it waits until
    /// the ingestor delivered it and is told so, although the `BUFFER` the ingestor declares by then
    /// answers what it keeps at once.
    #[nervix_primitives::test]
    async fn a_request_its_ingestor_owes_an_answer_waits_out_a_pause_that_answers_at_once() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = Runtime::default();
        attach_loopback_cluster(&runtime, &fixture_node()).await;
        let runtime = start_endpoint_ingestors(
            runtime,
            &domain,
            EndpointType::Http,
            &[EndpointIngestorFixture {
                name: &ingestor,
                mode: EndpointIngestMode::Ack {
                    max: nonzero!(8u16),
                    timeout: "30s".to_string(),
                },
                quiesce: IngestQuiesceMode::EndpointBuffer {
                    max_size: "1MiB".to_string(),
                    response: nervix_models::EndpointPauseResponse::AfterResume,
                },
            }],
            event_wire_format(),
        )
        .await;
        let mut delivered = subscribe_to_fixture_events(&runtime, &domain).await;
        let uploading = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .expect("the endpoint is installed");

        apply_endpoint_ingestors(
            &runtime,
            &domain,
            EndpointType::Http,
            &[EndpointIngestorFixture {
                name: &ingestor,
                mode: EndpointIngestMode::NoAck,
                quiesce: IngestQuiesceMode::EndpointBuffer {
                    max_size: "1MiB".to_string(),
                    response: nervix_models::EndpointPauseResponse::Immediate,
                },
            }],
            event_wire_format(),
        )
        .await;
        pause_fixture_domain(&runtime, &domain);
        {
            let cancellation = CancellationToken::new();
            let mut request = std::pin::pin!(uploading.dispatch(
                &runtime,
                br#"{"user_id":1}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &cancellation,
            ));
            assert_eq!(
                futures_util::poll!(request.as_mut()),
                std::task::Poll::Pending,
                "the request waits for its delivery"
            );
            runtime.sync_domains(&fixture_domain(&domain, DomainStatus::Running));
            runtime.release_domain_ingestor_quiesce(&domain);
            let (told, users) = futures_util::future::join(
                request,
                next_user_ids(&mut delivered, 1, "the request"),
            )
            .await;
            assert!(told.is_accepted(), "the request's client is told {told:?}");
            assert_eq!(users, vec![1]);
        }
        runtime.shutdown().await;
    }

    /// A body whose unfolding finds every data-path permit held waits for one while its request
    /// lasts and is accepted once a permit frees: a fully held semaphore is no reason to refuse it,
    /// and no unfolding refusal is counted.
    #[nervix_primitives::test]
    async fn endpoint_holds_a_body_whose_unfolding_finds_every_data_path_permit_held() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let executor = single_worker_executor();
        let runtime = start_endpoint_ingestor(
            Runtime::with_executor(executor.clone()),
            &domain,
            &ingestor,
            unfolding_wire_format(),
        )
        .await;

        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");

        let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
        let cancellation = CancellationToken::new();
        let mut held = std::pin::pin!(route.dispatch(
            &runtime,
            br#"{"user_id":7}"#,
            IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0)),
            &cancellation,
        ));
        assert!(
            nervix_primitives::time::timeout(std::time::Duration::from_millis(200), held.as_mut())
                .await
                .is_err(),
            "a fully held data-path semaphore holds the body back instead of refusing it"
        );
        filled.release().await;
        let accepted = held.await;
        assert_eq!(
            accepted,
            EndpointDispatchOutcome::NoAck(EndpointAdmission {
                accepted: 1,
                ..EndpointAdmission::default()
            })
        );
        let requests = endpoint_requests(&runtime, &domain, &ingestor);
        assert_eq!(
            Counted::of(&requests),
            Counted {
                accepted: 1,
                ..Counted::default()
            }
        );
        assert_eq!(
            runtime
                .inner
                .metrics
                .ingestor_unfolding_refused(
                    &domain,
                    &ingestor,
                    Unit::SINGLE,
                    None,
                    nervix_models::IngestorEntityKind::Http(
                        nervix_models::HttpIngestorEntity::Endpoint
                    ),
                )
                .get(),
            0,
            "a body that waited for a place was never refused"
        );
        runtime.shutdown().await;
    }

    /// A `MODE NO ACK` ingestor counts every request once under the outcome it reached: one it
    /// dispatched or its endpoint buffer retained as accepted and one its codec refused as a
    /// decode rejection. Every outcome is registered at zero, and `DESCRIBE INGESTOR` reports the
    /// same counts under `source:`.
    #[nervix_primitives::test]
    async fn an_unacknowledged_endpoint_counts_each_request_once_by_its_outcome() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");
        let requests = endpoint_requests(&runtime, &domain, &ingestor);
        assert_eq!(Counted::of(&requests), Counted::default());

        assert_eq!(route.refusal(), None);
        let dispatched = route
            .dispatch(
                &runtime,
                br#"{"user_id":7}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(br#"{"user_id":7}"#.len()),
                ),
                &CancellationToken::new(),
            )
            .await;
        assert!(dispatched.is_accepted());
        let undecodable = route
            .dispatch(
                &runtime,
                br#"{"user_id":"seven"}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(br#"{"user_id":"seven"}"#.len()),
                ),
                &CancellationToken::new(),
            )
            .await;
        assert!(
            undecodable.is_accepted(),
            "a body its codec refuses is consumed, so sending it again would not help"
        );
        let quiesce = runtime
            .ingestor_quiesce_control(&domain, &ingestor, Unit::SINGLE)
            .assured("a running ingestor holds its quiesce control");
        quiesce.engage(IngestorQuiesceCause::EntityHold);
        assert_eq!(
            route.refusal(),
            None,
            "the endpoint buffer takes requests while the ingestor is quiesced"
        );
        let buffered = route
            .dispatch(
                &runtime,
                br#"{"user_id":8}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(br#"{"user_id":8}"#.len()),
                ),
                &CancellationToken::new(),
            )
            .await;
        assert!(buffered.is_accepted());
        assert_eq!(quiesce.counters().buffered_records, 1);
        assert_eq!(
            Counted::of(&requests),
            Counted {
                accepted: 2,
                decode_rejected: 1,
                ..Counted::default()
            }
        );

        let described = runtime
            .describe_local_ingestor(
                &domain,
                &ingestor,
                Unit::SINGLE,
                nervix_models::IngestorEntityKind::Http(
                    nervix_models::HttpIngestorEntity::Endpoint,
                ),
            )
            .expect("the fixture's ingestor describes itself");
        let mut lines = Vec::new();
        for line in &described.source_metrics {
            if line.starts_with("nervix_ingestor_endpoint_requests_total{") {
                lines.push(line.as_str());
            }
        }
        assert_eq!(lines.len(), 6, "one line for every outcome: {lines:?}");
        assert!(
            lines[0]
                .contains(r#",connector="HTTP",entity="ENDPOINT",outcome="accepted"} total=2 "#),
            "{lines:?}"
        );
        assert!(
            lines[4].contains(r#",outcome="decode_rejected"} total=1 "#),
            "{lines:?}"
        );
        quiesce.release(IngestorQuiesceCause::EntityHold);
        runtime.shutdown().await;
    }

    /// An ingestor whose quiesce refuses the requests of a route it shares with an available
    /// ingestor counts each of them once, as does its quiesce's rejected counter. The route refuses
    /// a request before reading it only when every ingestor refuses it, and each ingestor counts
    /// that refusal once.
    #[nervix_primitives::test]
    async fn a_quiesced_ingestor_counts_each_request_of_a_shared_route_once() {
        let domain = domain("default");
        let held = named::<IngestorName>("held");
        let open = named::<IngestorName>("open");
        let runtime = start_endpoint_ingestors(
            Runtime::default(),
            &domain,
            EndpointType::Http,
            &[
                EndpointIngestorFixture {
                    name: &held,
                    mode: EndpointIngestMode::NoAck,
                    quiesce: reject_quiesce(),
                },
                EndpointIngestorFixture {
                    name: &open,
                    mode: EndpointIngestMode::NoAck,
                    quiesce: reject_quiesce(),
                },
            ],
            event_wire_format(),
        )
        .await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");
        assert_eq!(route.seats().len(), 2);
        let held_requests = endpoint_requests(&runtime, &domain, &held);
        let open_requests = endpoint_requests(&runtime, &domain, &open);
        let held_quiesce = runtime
            .ingestor_quiesce_control(&domain, &held, Unit::SINGLE)
            .assured("a running ingestor holds its quiesce control");
        let open_quiesce = runtime
            .ingestor_quiesce_control(&domain, &open, Unit::SINGLE)
            .assured("a running ingestor holds its quiesce control");

        held_quiesce.engage(IngestorQuiesceCause::EntityHold);
        assert_eq!(
            route.refusal(),
            None,
            "the open ingestor takes the request, so dispatch counts both ingestors' outcomes"
        );
        let shared = route
            .dispatch(
                &runtime,
                br#"{"user_id":7}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(br#"{"user_id":7}"#.len()),
                ),
                &CancellationToken::new(),
            )
            .await;
        assert_eq!(
            shared,
            EndpointDispatchOutcome::NoAck(EndpointAdmission {
                accepted: 1,
                rejected: 1,
                ..EndpointAdmission::default()
            })
        );
        assert_eq!(
            Counted::of(&held_requests),
            Counted {
                refused: 1,
                ..Counted::default()
            }
        );
        assert_eq!(held_quiesce.counters().rejected_total, 1);
        assert_eq!(
            Counted::of(&open_requests),
            Counted {
                accepted: 1,
                ..Counted::default()
            }
        );

        open_quiesce.engage(IngestorQuiesceCause::EntityHold);
        assert_eq!(
            route.refusal(),
            Some(EndpointDispatchOutcome::NoAck(EndpointAdmission {
                rejected: 2,
                retry_after: Some(Duration::from_secs(1)),
                ..EndpointAdmission::default()
            }))
        );
        assert_eq!(
            Counted::of(&held_requests),
            Counted {
                refused: 2,
                ..Counted::default()
            }
        );
        assert_eq!(held_quiesce.counters().rejected_total, 2);
        assert_eq!(
            Counted::of(&open_requests),
            Counted {
                accepted: 1,
                refused: 1,
                ..Counted::default()
            }
        );
        assert_eq!(open_quiesce.counters().rejected_total, 1);
        held_quiesce.release(IngestorQuiesceCause::EntityHold);
        open_quiesce.release(IngestorQuiesceCause::EntityHold);
        runtime.shutdown().await;
    }

    /// A `MODE ACK` ingestor counts a request refused for a full response window as busy, one its
    /// codec refused as a decode rejection and one refused while it is quiesced as refused.
    #[nervix_primitives::test]
    async fn an_acknowledged_endpoint_counts_each_request_once_by_its_outcome() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let executor = single_worker_executor();
        let runtime = start_endpoint_ingestors(
            Runtime::with_executor(executor.clone()),
            &domain,
            EndpointType::Http,
            &[EndpointIngestorFixture {
                name: &ingestor,
                mode: EndpointIngestMode::Ack {
                    max: nonzero!(1u16),
                    timeout: "30s".to_string(),
                },
                quiesce: reject_quiesce(),
            }],
            unfolding_wire_format(),
        )
        .await;
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");
        let requests = endpoint_requests(&runtime, &domain, &ingestor);
        {
            let lease = bound_intake(&route).assured("the fixture starts its endpoint ingestor");
            let EndpointRequestPolicy::Ack(window) = &lease.intake().request else {
                panic!("the fixture's ingestor answers each request once acknowledged");
            };
            let _slot = window
                .try_admit()
                .assured("the idle window has its only slot free");
            assert_eq!(
                route.refusal(),
                Some(EndpointDispatchOutcome::Ack(EndpointRequestReply {
                    outcome: EndpointRequestOutcome::NotAdmitted(
                        EndpointAdmissionRefusal::WindowFull
                    ),
                    retry_after: Some(Duration::from_secs(1)),
                }))
            );
            // A request that passed the pre-read check while a slot was free finds the window full
            // at dispatch, which counts it there instead.
            let raced = route
                .dispatch(
                    &runtime,
                    br#"{"user_id":7}"#,
                    IngestMetadataRow::headers(
                        &NoIngestHeaders,
                        &nervix_connector::NoIngestMetadata(br#"{"user_id":7}"#.len()),
                    ),
                    &CancellationToken::new(),
                )
                .await;
            let Some(raced) = raced.acknowledgement() else {
                panic!("an acknowledged ingestor answers the request with its outcome");
            };
            assert_eq!(
                raced.outcome,
                EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::WindowFull)
            );
        }
        assert_eq!(
            Counted::of(&requests),
            Counted {
                busy: 2,
                ..Counted::default()
            }
        );

        let undecodable = route
            .dispatch(
                &runtime,
                br#"{"user_id":"seven"}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(br#"{"user_id":"seven"}"#.len()),
                ),
                &CancellationToken::new(),
            )
            .await;
        let Some(undecodable) = undecodable.acknowledgement() else {
            panic!("an acknowledged ingestor answers the request with its outcome");
        };
        assert_eq!(
            undecodable.outcome,
            EndpointRequestOutcome::Refused(EndpointInputRefusal::Codec)
        );

        let quiesce = runtime
            .ingestor_quiesce_control(&domain, &ingestor, Unit::SINGLE)
            .assured("a running ingestor holds its quiesce control");
        quiesce.engage(IngestorQuiesceCause::EntityHold);
        let Some(EndpointDispatchOutcome::Ack(suspended)) = route.refusal() else {
            panic!("a quiesced acknowledged ingestor refuses the request before it is read");
        };
        assert_eq!(
            suspended.outcome,
            EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::Suspended)
        );
        assert_eq!(quiesce.counters().rejected_total, 1);
        // A request that passed the pre-read check before the quiesce is refused at dispatch,
        // and counted there once.
        let raced = route
            .dispatch(
                &runtime,
                br#"{"user_id":7}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(br#"{"user_id":7}"#.len()),
                ),
                &CancellationToken::new(),
            )
            .await;
        let Some(raced) = raced.acknowledgement() else {
            panic!("an acknowledged ingestor answers the request with its outcome");
        };
        assert_eq!(
            raced.outcome,
            EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::Suspended)
        );
        assert_eq!(quiesce.counters().rejected_total, 2);
        assert_eq!(
            Counted::of(&requests),
            Counted {
                busy: 2,
                refused: 2,
                decode_rejected: 1,
                ..Counted::default()
            }
        );
        quiesce.release(IngestorQuiesceCause::EntityHold);
        runtime.shutdown().await;
    }

    /// A body its codec refuses as it drains after resume leaves the buffer as a decode rejection.
    #[nervix_primitives::test]
    async fn a_retained_body_its_codec_refuses_leaves_the_buffer_as_a_decode_rejection() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let runtime = runtime_with_endpoint_ingestor(&domain, &ingestor).await;
        let mut errors = runtime.events().subscribe();
        let quiesce = runtime
            .ingestor_quiesce_control(&domain, &ingestor, nervix_models::Unit::SINGLE)
            .assured("a running ingestor holds its quiesce control");
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");

        quiesce.engage(IngestorQuiesceCause::EntityHold);
        let outcome = route
            .dispatch(
                &runtime,
                br#"{"user_id":"seven"}"#,
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &CancellationToken::new(),
            )
            .await;
        assert!(
            outcome.is_accepted(),
            "the quiesced ingestor retains the body"
        );
        assert_eq!(quiesce.counters().buffered_records, 1);
        quiesce.release(IngestorQuiesceCause::EntityHold);

        let RuntimeEvent::Error(message) =
            nervix_primitives::time::timeout(Duration::from_secs(10), errors.recv())
                .await
                .expect("the drain reports the body its codec refused")
                .expect("the node keeps its observers while it runs");
        let message = message.message;
        assert!(
            message.starts_with(
                "ingestor 'event_ingestor' message error in domain 'default': decode rejection "
            ),
            "the drain reports a decode rejection: {message}"
        );
        assert!(
            message.contains(
                "codec 'event_json' failed to parse field 'user_id': expected Integer, found a \
                 JSON string"
            ),
            "the report names the codec's own failure: {message}"
        );
        assert_eq!(
            quiesce.counters(),
            IngestorQuiesceCounters::default(),
            "the rejected body leaves the buffer"
        );
        runtime.shutdown().await;
    }

    /// A body `BUFFER` retained was already answered 202, so when every data-path permit is held
    /// as it drains after resume, its unfolding waits for one in the buffer, still counted there,
    /// instead of being reported and lost. Once a permit frees it is delivered, in order with the
    /// bodies retained after it.
    #[nervix_primitives::test]
    async fn a_retained_body_waits_for_a_data_path_permit_when_it_drains() {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_ingestor");
        let executor = single_worker_executor();
        let runtime = Runtime::with_executor(executor.clone());
        // The fixture places its relay on node-1, so the runtime joins as node-1 to own it and hand
        // what the ingestor delivers to the relay's subscribers.
        attach_loopback_cluster(
            &runtime,
            &ClusterNodeName::parse("node-1").expect("valid name"),
        )
        .await;
        let runtime =
            start_endpoint_ingestor(runtime, &domain, &ingestor, unfolding_wire_format()).await;
        let subscriber = RelaySubscriptionDefinition::new(
            Arc::new(compile_schema(&CreateSchema {
                labels: Default::default(),
                name: named("event"),
                fields: vec![SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            ResolvedParametrization::unparametrized(),
        );
        let mut delivered = runtime
            .subscribe_stream(&domain, &named("events"), &subscriber)
            .await
            .expect("the fixture's relay accepts a subscriber that describes its rows");
        let mut errors = runtime.events().subscribe();
        let quiesce = runtime
            .ingestor_quiesce_control(&domain, &ingestor, nervix_models::Unit::SINGLE)
            .assured("a running ingestor holds its quiesce control");
        let route = runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .assured("the fixture installs its endpoint route");

        quiesce.engage(IngestorQuiesceCause::EntityHold);
        for user_id in 1..=3 {
            let body = format!(r#"{{"user_id":{user_id}}}"#);
            let outcome = route
                .dispatch(
                    &runtime,
                    body.as_bytes(),
                    IngestMetadataRow::headers(
                        &NoIngestHeaders,
                        &nervix_connector::NoIngestMetadata(0),
                    ),
                    &CancellationToken::new(),
                )
                .await;
            assert!(
                outcome.is_accepted(),
                "the quiesced ingestor retains body {user_id}"
            );
        }
        let retained = quiesce.counters();
        assert_eq!(retained.buffered_records, 3);

        let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
        quiesce.release(IngestorQuiesceCause::EntityHold);
        // The drain reaches the first body's unfolding, which charges the payload's memory and
        // then waits for a data-path permit behind the fill's own waiting job.
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = executor.snapshot();
                if snapshot.semaphore(CpuSemaphore::DataPath).waiting > 1 {
                    return;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the resumed ingestor drains its buffer into the fully held data-path semaphore");
        assert_eq!(
            quiesce.counters(),
            retained,
            "a body waiting for a data-path permit stays retained with its bytes"
        );
        assert!(
            errors.recv().now_or_never().is_none(),
            "a body waiting for a data-path permit is not reported as an ingestor error"
        );

        filled.release().await;
        // The relay may carry several bodies in one batch, so the rows are read across batches.
        let mut user_ids = Vec::new();
        while user_ids.len() < 3 {
            nervix_primitives::task::consume_budget().await;
            let batch = nervix_primitives::time::timeout(Duration::from_secs(10), delivered.recv())
                .await
                .expect("a retained body is delivered once a data-path permit frees")
                .expect("the relay keeps its subscriber while the ingestor runs");
            for row in 0..batch.batch.batch().num_rows() {
                user_ids.push(
                    batch
                        .batch
                        .value(row, "user_id")
                        .expect("a delivered row reads its own field"),
                );
            }
        }
        assert_eq!(
            user_ids,
            vec![
                Some(RuntimeValue::I64(1)),
                Some(RuntimeValue::I64(2)),
                Some(RuntimeValue::I64(3)),
            ],
            "every retained body is delivered once, in the order it arrived"
        );
        assert_eq!(quiesce.counters().buffered_records, 0);
        assert_eq!(quiesce.counters().buffered_bytes, 0);
        runtime.shutdown().await;
    }
}

#[cfg(test)]
#[path = "endpoint_websocket_tests.rs"]
mod websocket_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "endpoint_shuttle_tests.rs"]
mod shuttle_tests;
