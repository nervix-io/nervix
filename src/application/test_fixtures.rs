//! Fixtures the application's unit tests share.
//!
//! A fixture lives here only when tests in more than one application module build the same
//! value: parsed arguments, TLS material, a running session service, and the models a command
//! is given. A fixture used by one module belongs in that module's own test module instead.
//! The runtime's unit tests bind their loopback interconnect through this module as well, so the
//! TLS material a transport authenticates with is generated in one place.
//!
//! The checks every forwarded client stream holds its frames to, which the client producer link
//! and the client consumer stream properties share, are in [`duplex_frame_checks`].

pub(in crate::application) mod duplex_frame_checks;

use std::{net::SocketAddr, path::PathBuf, time::Duration};

use ahash::RandomState;
use clap::Parser;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{CommandRequest, SuggestRequest};
#[cfg(feature = "testing")]
use nervix_consensus::ConsensusTestProbe;
use nervix_consensus::{
    Consensus, ConsensusSettings, Proposer, RaftRetentionSettings, RaftTimings,
};
use nervix_execution::Executor;
use nervix_interconnect::{
    IncomingEnvelopes, TlsConfigBundle, Transport, TransportClock, TransportOptions,
};
use nervix_models::{
    AckMode, ClusterNodeName, CommandExecutionReference, CreateDeduplicator, CreateEmitter,
    CreateIngestor, CreateJunction, CreateSchema, CreateWasmProcessor, DomainConfig, DomainName,
    DomainPace, DomainStartPoint, DomainState, DomainStatus, EmitterEntity, IngestorEntity,
    KafkaIngestor, KafkaOffsetMode, KafkaTopicIngestor, Model, ModelKind, ModelName, NodeEndpoint,
    NodeParametrization, NodePlacement, NodeRef, NodeSchedule, NodeServiceUrl, PlacementGroup,
    ProcessorInputs, ProcessorOutputs, ScheduledDomain, ScheduledUnit, SchemaFingerprint,
    SyslogCollectorEmitter, SyslogEmitter, TransactionLifecycle, TransactionPosition,
    WasmProcessorLimits,
};
use nervix_primitives::{
    collections::DashMap,
    sync::{Arc, CancellationToken, StdArc},
    unmodeled::sync::atomic::{AtomicU64, Ordering},
};
use nonzero_ext::nonzero;
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
    SanType,
};

#[cfg(feature = "shuttle")]
use super::shutdown::{
    ShutdownCoordinator, ShutdownMoveOutcome, ShutdownPhaseOutcome, ShutdownRequest,
    TerminalTeardownStep,
};
use super::{
    Args,
    command_result::{CommandResponse, CommandResult},
    session::admission::RequestAdmission,
    session_service::{SessionEvents, SessionServiceImpl, SessionServiceInner},
    subscription::{SessionSubscriptions, SubscriptionInterests, SubscriptionSampler},
    tls::HttpsListenerCertificates,
};
use crate::{
    ConfiguredFaultInjection, cluster, registry::Registry, resource::ResourceStore,
    runtime::Runtime, runtime_schema,
};

/// The next identity of a test database and the port block of a test node. The unit tests of one
/// process run in parallel and each needs its own, so the identities belong to the process rather
/// than to any test or model.
static NEXT_TEST_ID: AtomicU64 = AtomicU64::new(1);

/// A fresh execution reference, as a client generates one for each command it sends.
pub(in crate::application) fn test_execution_reference() -> CommandExecutionReference {
    CommandExecutionReference::parse(uuid::Uuid::now_v7().to_string())
        .assured("a UUIDv7 in its hyphenated form is a valid execution reference")
}

/// An execution reference whose retry validity of `validity` ends `left` from now, as a client
/// generated it that much earlier.
#[cfg(feature = "testing")]
pub(in crate::application) fn expiring_execution_reference(
    validity: Duration,
    left: Duration,
) -> CommandExecutionReference {
    let issued_at = nervix_primitives::time::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .assured("a test runs after the Unix epoch")
        .checked_add(left)
        .assured("the wall clock is far from its end")
        .checked_sub(validity)
        .assured("a retry validity is shorter than the time since the Unix epoch");
    let millis = u64::try_from(issued_at.as_millis())
        .assured("milliseconds since the Unix epoch fit 64 bits");
    CommandExecutionReference::parse(
        uuid::Builder::from_unix_timestamp_millis(millis, &[9; 10])
            .into_uuid()
            .to_string(),
    )
    .assured("a UUIDv7 in its hyphenated form is a valid execution reference")
}

/// A session command request for `query` in `domain`, with its own execution reference.
///
/// Tests that append to a transaction or fence a commit set the expectation fields themselves;
/// every other test runs a command that expects nothing of a transaction.
pub(in crate::application) fn test_command_request(query: &str, domain: &str) -> CommandRequest {
    CommandRequest {
        query: query.to_string(),
        domain: Some(named(domain)),
        execution_reference: test_execution_reference(),
        expected_transaction_position: None,
        expected_preview: None,
    }
}

impl SessionServiceImpl {
    /// Serves `request` as one command of the session `subscriptions` holds, admitting it as soon
    /// as it asks, and returns the result with where it came from.
    pub(in crate::application) async fn test_command_response(
        &self,
        request: CommandRequest,
        subscriptions: &mut SessionSubscriptions,
    ) -> CommandResponse {
        // This fixture drives service commands without the application's background tasks.
        self.inner
            .licensing
            .refresh(&self.inner.consensus.observer());
        let admission = RequestAdmission::default();
        self.process_command(
            request,
            subscriptions,
            &admission,
            None,
            &mut super::command_result::discard_command_record,
        )
        .await
        .verified("no test cancels the admission it created above")
    }

    /// Serves `request` as one command of the session `subscriptions` holds.
    pub(in crate::application) async fn test_command(
        &self,
        request: CommandRequest,
        subscriptions: &mut SessionSubscriptions,
    ) -> CommandResult {
        self.test_command_response(request, subscriptions)
            .await
            .result
    }

    /// Starts `domain` through `START`, as a client starts it, and returns once the start
    /// answered successfully.
    #[cfg(feature = "testing")]
    pub(in crate::application) async fn test_start_domain(&self, domain: &str) {
        let mut subscriptions = SessionSubscriptions::new();
        let started = self
            .test_command(test_command_request("START;", domain), &mut subscriptions)
            .await;
        assert!(started.succeeded(), "the test domain starts: {started:?}");
        subscriptions.stop_all().await;
    }
}

pub(in crate::application) struct TestTlsFiles {
    _directory: tempfile::TempDir,
    pub(in crate::application) ca: PathBuf,
    pub(in crate::application) certificate: PathBuf,
    pub(in crate::application) private_key: PathBuf,
}

/// The certificate authority of one test cluster. The nodes it issues trust it, and so each other,
/// as the members of a cluster do.
pub(crate) struct TestCertificateAuthority {
    certificate: rcgen::Certificate,
    key: KeyPair,
}

impl TestCertificateAuthority {
    pub(crate) fn generate() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
        ];
        let key = KeyPair::generate().expect("test CA key should generate");
        let certificate = params.self_signed(&key).expect("test CA should self-sign");
        Self { certificate, key }
    }

    /// The TLS material of `node_id` in `cluster_id`, signed by this authority.
    fn issue(&self, cluster_id: &str, node_id: &ClusterNodeName) -> TestTlsFiles {
        let mut node_params =
            CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".to_string()])
                .expect("test endpoint SANs should be valid");
        node_params.subject_alt_names.push(SanType::URI(
            format!("nervix://cluster/{cluster_id}/node/{node_id}")
                .try_into()
                .expect("test identity URI should be IA5"),
        ));
        node_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        node_params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let node_key = KeyPair::generate().expect("test node key should generate");
        let certificate = node_params
            .signed_by(&node_key, &self.certificate, &self.key)
            .expect("test node certificate should sign");

        let directory = tempfile::tempdir().expect("test TLS directory should be created");
        let ca_path = directory.path().join("ca.pem");
        let certificate_path = directory.path().join("node.pem");
        let private_key_path = directory.path().join("node-key.pem");
        std::fs::write(&ca_path, self.certificate.pem()).expect("test CA should be written");
        std::fs::write(&certificate_path, certificate.pem())
            .expect("test certificate should be written");
        std::fs::write(&private_key_path, node_key.serialize_pem())
            .expect("test private key should be written");
        TestTlsFiles {
            _directory: directory,
            ca: ca_path,
            certificate: certificate_path,
            private_key: private_key_path,
        }
    }

    /// A loopback interconnect for `node_id` in `cluster_id`, which authenticates every other
    /// interconnect this authority issued.
    pub(crate) async fn interconnect(
        &self,
        cluster_id: &str,
        node_id: &ClusterNodeName,
    ) -> Transport {
        let (transport, _incoming) = self.receiving_interconnect(cluster_id, node_id).await;
        transport
    }

    /// A loopback interconnect as [`Self::interconnect`] binds one, with what it receives for its
    /// application.
    pub(crate) async fn receiving_interconnect(
        &self,
        cluster_id: &str,
        node_id: &ClusterNodeName,
    ) -> (Transport, IncomingEnvelopes) {
        let addr = "127.0.0.1:0"
            .parse()
            .expect("ephemeral interconnect address must parse");
        self.interconnect_at(
            cluster_id,
            node_id,
            addr,
            TransportOptions::default(),
            Executor::default(),
        )
        .await
    }

    /// A loopback interconnect as [`Self::interconnect`] binds one, listening on `addr` under
    /// `options` and charging `executor`, with what it receives for its application.
    pub(crate) async fn interconnect_at(
        &self,
        cluster_id: &str,
        node_id: &ClusterNodeName,
        addr: SocketAddr,
        options: TransportOptions,
        executor: Executor,
    ) -> (Transport, IncomingEnvelopes) {
        let files = self.issue(cluster_id, node_id);
        let tls = TlsConfigBundle::from_pem_files(
            &files.ca,
            &files.certificate,
            &files.private_key,
            TransportClock::system(),
        )
        .expect("test TLS bundle should load");
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the host's resolver configuration should load");
        Transport::bind(
            addr,
            nervix_interconnect::TransportIdentity {
                cluster_id: cluster_id.to_string(),
                node_id: node_id.clone(),
                advertised_host: "127.0.0.1".to_string(),
                join_terms: super::NodeSettings::default().join_terms(),
            },
            tls,
            options,
            executor,
            nervix_interconnect::PeerResolver::new(dns),
        )
        .await
        .expect("test transport should bind")
    }
}

/// The TLS material of `node_id` in `cluster_id`, under an authority of its own.
pub(in crate::application) fn test_tls_files(
    cluster_id: &str,
    node_id: &ClusterNodeName,
) -> TestTlsFiles {
    TestCertificateAuthority::generate().issue(cluster_id, node_id)
}

fn test_db_path() -> PathBuf {
    let id = NEXT_TEST_ID.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("nervix-session-test-{}-{id}", std::process::id()))
}

pub(in crate::application) fn test_addr(base_port: u16) -> std::net::SocketAddr {
    format!("127.0.0.1:{base_port}")
        .parse()
        .expect("valid socket addr")
}

/// The url a test node advertises for a service it serves at `addr`.
pub(crate) fn test_service_url(addr: std::net::SocketAddr) -> NodeServiceUrl {
    NodeServiceUrl::new("http", &NodeEndpoint::from(addr))
        .expect("a loopback address and port form a url")
}

pub(in crate::application) fn test_args(extra: &[&str]) -> Args {
    let mut args = vec![
        "nervix-server",
        "--node-id",
        "node-1",
        "--interconnect-tls-ca",
        "ca.pem",
        "--interconnect-tls-cert",
        "node.pem",
        "--interconnect-tls-key",
        "node-key.pem",
    ];
    args.extend_from_slice(extra);
    Args::parse_from(args)
}

pub(in crate::application) fn try_test_args(extra: &[&str]) -> Result<Args, clap::Error> {
    let mut args = vec![
        "nervix-server",
        "--node-id",
        "node-1",
        "--interconnect-tls-ca",
        "ca.pem",
        "--interconnect-tls-cert",
        "node.pem",
        "--interconnect-tls-key",
        "node-key.pem",
    ];
    args.extend_from_slice(extra);
    Args::try_parse_from(args)
}

pub(in crate::application) fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).expect("valid name")
}

pub(in crate::application) fn command_transaction_state(
    result: &CommandResult,
) -> Option<TransactionLifecycle> {
    let status = result.transaction.as_ref()?;
    Some(status.lifecycle().clone())
}

pub(in crate::application) fn string_branch_key(
    field: &str,
    value: &str,
) -> Option<crate::runtime::BranchKey> {
    crate::runtime::BranchKey::from_fields([(
        named(field),
        runtime_schema::RuntimeValue::String(value.to_string()),
    )])
    .expect("test branch key must be non-empty")
    .into()
}

fn test_node_name(id: impl std::fmt::Display) -> ClusterNodeName {
    ClusterNodeName::parse(&format!("test-node-{id}"))
        .expect("test node names satisfy the name grammar")
}

/// Builds the service the way `run` does, with test defaults for everything the caller does
/// not supply. Every scenario in this module needs the same shape, so they share one builder
/// rather than repeating the field list.
fn test_session_service(
    cluster: Arc<cluster::ClusterHandle>,
    consensus: &Consensus,
    registry: Arc<Registry>,
    resource_store: StdArc<ResourceStore>,
    interconnect: Transport,
    application_progress: super::completion::ApplicationProgressState,
    runtime: Runtime,
) -> SessionServiceImpl {
    let https_certificates = HttpsListenerCertificates::new(
        &resource_store,
        &ConfiguredFaultInjection::default(),
        &cluster,
        runtime.outward_tls().clone(),
    );
    let parameters = consensus
        .observer()
        .cluster_parameters()
        .expect("the fixture committed its initial parameter record before building its service");
    runtime.install_cluster_parameters(parameters.values);
    runtime.set_construction_parameters(parameters);
    let subscription_interests = SubscriptionInterests::new(cluster.clone(), runtime.metrics());
    let client_links = super::client_link_bounds::ClientLinkBounds::new(
        runtime.executor().limits().relay_encoded_bytes,
        ubyte::ByteUnit::Byte(interconnect.local_receive_bounds().relay_batch_bytes.get()),
    )
    .assured("the fixture's relay bounds are the declared defaults, megabytes of room per frame");
    let client_producers = super::client_producers::ClientProducerRouter::new(
        runtime.clone(),
        interconnect.clone(),
        consensus.proposer().local_node_id().clone(),
        nervix_models::ClientLinkCapabilities::default(),
        client_links,
    );
    let client_consumers = super::client_consumers::ClientConsumerRouter::new(
        runtime.clone(),
        interconnect.clone(),
        consensus.proposer().local_node_id().clone(),
        nervix_models::ClientLinkCapabilities::default(),
        client_links,
    );
    let client_endpoint_availability =
        super::client_endpoint_availability::ClientEndpointAvailability::new(
            runtime.clone(),
            interconnect.clone(),
            consensus.proposer().local_node_id().clone(),
        );
    let traffic = super::client_traffic::ClientTraffic::new(runtime.metrics().client_traffic());
    let licensing = crate::licensing::PolicyHandle::new(&consensus.observer());
    let run = nervix_models::ClusterNodeIdentity::new(
        consensus.proposer().local_node_id().clone(),
        cluster.local_incarnation(),
    );
    let node_memory = super::node_memory::NodeMemoryReader::new(
        run.clone(),
        Vec::new(),
        crate::capacity::HostMemorySource::default(),
        runtime.clone(),
    );
    SessionServiceImpl {
        inner: Arc::new(SessionServiceInner {
            licensing,
            raft_timings: RaftTimings::default(),
            operational: nervix_models::NodeOperationalCapabilities::default(),
            session_limits: nervix_client_wire::SessionLimits::from(
                nervix_models::SessionCapabilities::default().bounds(),
            ),
            licensing_requests: super::licensing::LicensingRequests::default(),
            licensing_test_support: super::licensing::ConfiguredLicensingTestSupport::default(),
            cluster: cluster.clone(),
            consensus: consensus.proposer(),
            consensus_administrator: consensus.administrator(),
            resource_store,
            https_certificates,
            runtime,
            node_memory,
            runtime_admission: Arc::new(super::runtime_admission::RuntimeAdmission::new(
                run,
                nervix_models::NodeOperationalCapabilities::default()
                    .control_plane
                    .runtime_state_retry_interval(),
                registry,
                crate::ConfiguredFaultInjection::default(),
            )),
            initialization: {
                let state = Arc::new(super::node_initialization::NodeInitialization::default());
                state.complete();
                state
            },
            admission_shutdown: CancellationToken::new(),
            drain_support_shutdown: CancellationToken::new(),
            events: SessionEvents::new(16),
            leadership: super::session::leadership::LeadershipPublication::new(),
            subscription_interests,
            subscription_sampler: SubscriptionSampler::default(),
            client_producers,
            client_consumers,
            client_endpoint_availability,
            interconnect,
            drain_peers: Default::default(),
            hold_endings: Default::default(),
            state_change_runs: Default::default(),
            completion_exchanges: super::completion::CompletionExchanges::new(),
            domain_clock_attachments: super::domain_clock::DomainClockAttachments::new(
                application_progress.identity(),
            )
            .0,
            application_progress,
            service_tasks: super::service_tasks::ServiceTasks::default(),
            authentication_pacing: SessionServiceImpl::new_authentication_pacing(
                &nervix_models::ControlPlaneCapabilities::default(),
            ),
            authentication_salts: super::authentication::AuthenticationSalts::generate(),
            traffic,
            transaction_bindings: DashMap::with_hasher(RandomState::new()),
            command_executions: super::command_execution::CommandExecutionOwners::default(),
            domain_stops: super::domain_stop::DomainStops::default(),
            domain_syncs: super::domain_sync::DomainSyncs::default(),
            prepared_takeovers: Default::default(),
            transaction_executions: DashMap::with_hasher(RandomState::new()),
            transaction_recovery: Default::default(),
            ownership_handoff_operations: nervix_primitives::sync::Mutex::new(()),
            move_runs: Default::default(),
            resource_upload_executions: Default::default(),
            resource_replication_executions: DashMap::with_hasher(RandomState::new()),
            retained_backups: Default::default(),
            coordinated_captures: Default::default(),
            backup_stage_additions: nervix_primitives::sync::watch::channel(0).0,
            restore_archives: Default::default(),
            continuations: crate::state_inspection_cursor::ContinuationSeal::new(
                consensus.proposer().local_node_id().clone(),
            ),
        }),
    }
}

/// The ceiling a unit test gives its transport's teardown: ten seconds, so a stream a test still
/// holds is cut instead of hanging the test.
pub(crate) fn test_teardown_ceiling() -> Option<nervix_interconnect::ExchangeDeadline> {
    Some(nervix_interconnect::ExchangeDeadline::OperationCeiling(
        nervix_primitives::time::Instant::now()
            .checked_add(Duration::from_secs(10))
            .assured("ten seconds from now fits the monotonic clock"),
    ))
}

/// Publishes to `service`'s transport a membership that lists this node alone, so every other node
/// a test names has left the cluster and a request to it ends at once with `TargetLeft`.
pub(in crate::application) fn publish_membership_of_this_node_alone(service: &SessionServiceImpl) {
    let local = service.inner.consensus.local_node_id().clone();
    service
        .inner
        .interconnect
        .replace_live_nodes(&std::collections::BTreeSet::from([local]));
}

/// A loopback interconnect for `node_id` in `cluster_id`, under an authority of its own.
pub(crate) async fn test_interconnect(cluster_id: &str, node_id: &ClusterNodeName) -> Transport {
    TestCertificateAuthority::generate()
        .interconnect(cluster_id, node_id)
        .await
}

/// The model a schedule entry of `kind` carries in these tests.
///
/// A schedule entry reports the kind of the configuration it holds, so a test that wants an
/// entry of a kind has to configure a node of that kind.
fn model_of_kind(identifier_raw: &str, kind: ModelKind) -> Model {
    match kind {
        ModelKind::Ingestor => Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named(identifier_raw),
            output_routes: ProcessorOutputs::new(Vec::new()),
            input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source: IngestorEntity::Kafka(KafkaIngestor::Topic(KafkaTopicIngestor {
                    client: named("kafka_main"),
                    topic: named("notifications"),
                    offset_mode: KafkaOffsetMode::Domain,
                    instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                    mode: nervix_models::KafkaIngestMode::AckSequential {
                        timeout: "5s".to_string(),
                        retry_policy: nervix_models::RetryPolicy {
                            backoff: "1s".to_string(),
                            max_backoff: "30s".to_string(),
                        },
                    },
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                })),
                codec: named("events_codec"),
            }),
            timestamp_source: None,
            error_arms: nervix_models::ErrorArms::NONE,
            filter_where: None,
        }),
        ModelKind::Emitter => Model::Emitter(CreateEmitter {
            labels: Default::default(),
            memory_request: None,
            instances: nervix_models::EmitterInstances::ONE,
            name: named(identifier_raw),
            from: ProcessorInputs::new(Vec::new(), Vec::new()),
            body: nervix_models::EmitterBody::Values,
            envelope: Box::new(nervix_models::EmitterEnvelope::default()),
            connector: Box::new(EmitterEntity::Syslog(SyslogEmitter::Collector(
                SyslogCollectorEmitter {
                    mode: nervix_models::SyslogCollectorPublishingMode::NoAck {
                        retry_policy: nervix_models::EmitterRetryPolicy {
                            pacing: nervix_models::RetryPolicy {
                                backoff: "1s".to_string(),
                                max_backoff: "30s".to_string(),
                            },
                            give_up_after: None,
                            lost_in_flight: None,
                        },
                    },
                    client: named("syslog_forwarder"),
                },
            ))),
            batch: None,
            flush_policy: nervix_models::FlushPolicy::Immediate,
            error_arms: nervix_models::ErrorArms::NONE,
            mode: AckMode::Attached,
            construction: nervix_models::RouteConstruction::default(),
            materialized_state: Vec::new(),
        }),
        ModelKind::Junction => Model::Junction(CreateJunction {
            labels: Default::default(),
            memory_request: None,
            name: named(identifier_raw),
            from: ProcessorInputs::new(Vec::new(), Vec::new()),
            output_routes: ProcessorOutputs::new(Vec::new()),
            parametrized_by: NodeParametrization::unparametrized(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        }),
        ModelKind::Deduplicator => Model::Deduplicator(CreateDeduplicator {
            labels: Default::default(),
            memory_request: None,
            name: named(identifier_raw),
            from: ProcessorInputs::new(Vec::new(), Vec::new()),
            output_routes: ProcessorOutputs::new(Vec::new()),
            deduplicate_on: nervix_models::ProcessorKey {
                schema: named("test_key"),
                inherit: Some(nervix_models::Inheritance::All),
                assignments: Vec::new(),
            },
            max_time: "1m".to_string(),
            parametrized_by: NodeParametrization::unparametrized(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        }),
        ModelKind::WasmProcessor => Model::WasmProcessor(CreateWasmProcessor {
            labels: Default::default(),
            memory_request: None,
            name: named(identifier_raw),
            from: ProcessorInputs::new(Vec::new(), Vec::new()),
            output_routes: ProcessorOutputs::new(Vec::new()),
            parametrized_by: NodeParametrization::unparametrized(),
            resource: named("guest_bundle"),
            resource_version: 1,
            file: "processors/guest.wasm".to_string(),
            limits: WasmProcessorLimits {
                max_fuel: nonzero!(1_000_000u64),
                max_memory_bytes: nonzero!(67_108_864u64),
                max_table_elements: 4_096,
            },
            error_arms: nervix_models::ErrorArms::NONE,
            rejected_state_policy: Default::default(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        }),
        ModelKind::Client => Model::ClientSyslog(nervix_models::CreateClientSyslog {
            labels: Default::default(),
            name: named(identifier_raw),
            mount: None,
            config: Default::default(),
        }),
        ModelKind::Schema => Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named(identifier_raw),
            fields: Vec::new(),
        }),
        other => panic!("no schedule fixture configures a {} node", other.as_str()),
    }
}

pub(in crate::application) fn node_named(raw: &str) -> ClusterNodeName {
    ClusterNodeName::parse(raw).expect("valid name")
}

pub(in crate::application) fn scheduled_node(
    identifier_raw: &str,
    kind: ModelKind,
) -> NodeSchedule {
    NodeSchedule::new(
        model_of_kind(identifier_raw, kind),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(
        Some(ClusterNodeName::parse("node-1").expect("valid name")),
        vec![ClusterNodeName::parse("node-1").expect("valid name")],
    )
}

pub(in crate::application) fn scheduled_node_on(
    identifier_raw: &str,
    kind: ModelKind,
    node: &str,
) -> NodeSchedule {
    let node = ClusterNodeName::parse(node).expect("valid name");
    NodeSchedule::new(
        model_of_kind(identifier_raw, kind),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(Some(node.clone()), vec![node])
}

pub(in crate::application) fn placement_member(identifier_raw: &str, kind: ModelKind) -> NodeRef {
    NodeRef::new(kind, named::<ModelName>(identifier_raw))
}

pub(in crate::application) fn placement_group(members: Vec<NodeRef>) -> PlacementGroup {
    PlacementGroup {
        members: members
            .into_iter()
            .map(|node| nervix_models::NodeUnitRef::new(node, nervix_models::Unit::SINGLE))
            .collect(),
    }
}

/// Where the node at `index` of the domain's Models runs its units.
pub(in crate::application) fn placement(
    scheduled: &ScheduledDomain,
    index: usize,
) -> &NodePlacement {
    let (identity, _) = scheduled
        .schedule
        .nodes
        .get_index(index)
        .expect("the fixture schedules this many nodes");
    scheduled.placement.of(identity)
}

/// The one unit of the node at `index` of the domain's Models.
pub(in crate::application) fn single_unit(
    scheduled: &ScheduledDomain,
    index: usize,
) -> &ScheduledUnit {
    placement(scheduled, index).single_unit()
}

pub(in crate::application) async fn create_test_domain(consensus: &Proposer, raw: &str) {
    let domain = DomainName::parse(raw).expect("valid domain");
    let state = DomainState {
        labels: nervix_models::EntityLabels::default(),
        id: domain,
        config: DomainConfig {
            pace: DomainPace::Paced {
                period: "30s"
                    .parse()
                    .assured("thirty seconds is a positive fixture cadence"),
                skew: "1s"
                    .parse()
                    .assured("one second fits the fixture skew representation"),
            },
        },
        status: DomainStatus::Stopped,
        start_version: 0,
        last_start: DomainStartPoint::Resume,
        clock: None,
        stop: None,
    };

    for attempt in 0..50 {
        if consensus.put_domain(state.clone(), None).await.is_ok() {
            return;
        }
        nervix_primitives::time::sleep(Duration::from_millis(20)).await;
        assert!(attempt < 49, "test domain should persist");
    }
}

/// A session service built on a throwaway database, handed back with the registry that
/// service shares and the directory the test must remove when it finishes.
pub(in crate::application) struct TestService {
    pub(in crate::application) service: SessionServiceImpl,
    pub(in crate::application) registry: Arc<Registry>,
    pub(in crate::application) path: PathBuf,
}

#[cfg(feature = "testing")]
pub(in crate::application) async fn build_test_service(
    create_default_domain_flag: bool,
) -> TestService {
    build_test_service_inner(create_default_domain_flag, None, Runtime::new())
        .await
        .0
}

#[cfg(not(feature = "testing"))]
pub(in crate::application) async fn build_test_service(
    create_default_domain_flag: bool,
) -> TestService {
    build_test_service_inner(create_default_domain_flag, Runtime::new())
        .await
        .0
}

/// A service whose runtime admits its work through `executor`, so a test can fill a class the
/// service's own work is admitted into.
#[cfg(feature = "testing")]
pub(in crate::application) async fn build_test_service_with_executor(
    create_default_domain_flag: bool,
    executor: nervix_execution::Executor,
) -> TestService {
    build_test_service_inner(
        create_default_domain_flag,
        None,
        Runtime::with_executor(executor),
    )
    .await
    .0
}

/// A service whose runtime consults `fault_injection`, so a test can arm the failures and waits
/// the service's seams take.
#[cfg(feature = "testing")]
pub(in crate::application) async fn build_test_service_with_fault_injection(
    create_default_domain_flag: bool,
    fault_injection: crate::FaultInjection,
) -> TestService {
    build_test_service_inner(
        create_default_domain_flag,
        None,
        Runtime::with_fault_injection(fault_injection),
    )
    .await
    .0
}

#[cfg(feature = "testing")]
pub(in crate::application) async fn build_test_service_with_probe(
    create_default_domain_flag: bool,
    probe: ConsensusTestProbe,
) -> TestService {
    build_test_service_inner(create_default_domain_flag, Some(probe), Runtime::new())
        .await
        .0
}

/// Returns the running consensus owner so a test can join its storage work before removing files.
pub(in crate::application) async fn build_test_service_inner(
    create_default_domain_flag: bool,
    #[cfg(feature = "testing")] probe: Option<ConsensusTestProbe>,
    runtime: Runtime,
) -> (TestService, Consensus) {
    // A test service stands for a node that has started, which loaded ONNX Runtime first.
    crate::runtime::loaded_onnx_environment();
    let path = test_db_path();
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).expect("test db directory should exist");
    let registry = Arc::new(Registry::new());
    let id = u16::try_from(NEXT_TEST_ID.fetch_add(1, Ordering::Relaxed))
        .verified("this suite reserves far fewer than u16::MAX test identifiers");
    let grpc_addr = test_addr(
        64000u16
            .checked_add(id)
            .assured("the test id fits inside the port block this suite reserves"),
    );
    let expected_leader = test_node_name(id);
    let interconnect = test_interconnect("test", &expected_leader).await;
    let executor = nervix_execution::Executor::default();
    let settings = ConsensusSettings {
        operations: nervix_consensus::RaftOperationSettings::default(),
        database: nervix_models::DatabaseSettings::<nervix_models::ConsensusDatabase>::default()
            .capabilities(None),
        licensing: nervix_consensus::LicensingEnvironment::default(),
        cluster_name: "test".to_string(),
        node_id: expected_leader.clone(),
        interconnect_advertise_addr: interconnect.local_addr().into(),
        interconnect: interconnect.clone(),
        executor,
        raft_timings: RaftTimings::resolve(Some(Duration::from_millis(25)))
            .expect("the fixture's Raft heartbeat is valid"),
        raft_retention: RaftRetentionSettings::default(),
        database_failures: nervix_models::LocalDatabaseFailures::unowned(
            nervix_models::LocalDatabase::Consensus,
        ),
        largest_membership: crate::cluster::LARGEST_MEMBERSHIP,
    };
    #[cfg(feature = "testing")]
    let consensus = match probe {
        Some(probe) => {
            Consensus::open_with_test_probe(path.join("consensus"), settings, probe).await
        }
        None => Consensus::open(path.join("consensus"), settings).await,
    };
    #[cfg(not(feature = "testing"))]
    let consensus = Consensus::open(path.join("consensus"), settings).await;
    let consensus = consensus.expect("consensus should open");
    consensus
        .administrator()
        .maybe_initialize()
        .await
        .expect("single-node consensus should initialize");
    // Every service a test builds acts as the leader of its single-node consensus, and a loaded
    // machine can take well over a second to elect it. The fixture waits for that election, bounded
    // generously at a minute of polls, and fails here rather than hand a test a node that does not
    // lead yet.
    let mut leading = false;
    for _ in 0..3_000 {
        nervix_primitives::task::consume_budget().await;
        if consensus.observer().current_leader().await.as_ref() == Some(&expected_leader) {
            leading = true;
            break;
        }
        nervix_primitives::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        leading,
        "the single-node test consensus did not elect node '{expected_leader}'"
    );
    let data_memory = std::num::NonZeroU64::new(runtime.executor().data_limits().data.as_u64())
        .assured("the fixture's executor validates a positive Data limit");
    let default_receive_bytes =
        nervix_models::ClusterParameterValues::default().endpoint_websocket_receive_bytes();
    // A deliberately small test executor keeps its budget by seeding the smallest receive limits.
    let small_websocket_limit = (data_memory.get() < default_receive_bytes).then_some(1);
    consensus
        .proposer()
        .seed_cluster_parameters(
            nervix_models::ClusterParameterValues::resolve(
                nervix_models::ClusterParameterSeedValues {
                    password_iterations: Some(nervix_models::PasswordIterations::MINIMUM),
                    endpoint_websocket_max_message_bytes: small_websocket_limit,
                    endpoint_websocket_max_frame_bytes: small_websocket_limit,
                    ..Default::default()
                },
            )
            .assured("the fixture's explicit password cost is within the declared bound"),
        )
        .await
        .assured("the elected fixture leader commits its initial policy");
    if create_default_domain_flag {
        create_test_domain(&consensus.proposer(), "default").await;
    }
    let interconnect_addr = interconnect.local_addr();
    let cluster = Arc::new(
        cluster::start_cluster(cluster::ClusterSettings {
            cluster_id: "test".to_string(),
            node_id: expected_leader,
            grpc_listen_addr: grpc_addr,
            client_advertise_url: test_service_url(grpc_addr),
            console_advertise_url: test_service_url(grpc_addr),
            interconnect_advertise_addr: interconnect_addr.into(),
            bootstrap_host: None,
            recovered_members: Default::default(),
            interconnect: interconnect.clone(),
            membership: crate::cluster::MembershipSettings::default(),
            session_notice_capacity: nervix_models::SessionCapabilities::default()
                .notice_capacity(),
            prerequisites: interconnect.local_prerequisites(),
            fault_injection: Default::default(),
        })
        .await
        .expect("cluster should start"),
    );
    let application_progress =
        super::completion::ApplicationProgressState::new(cluster.local_node_identity().await);
    consensus
        .proposer()
        .announce_node_record(nervix_models::NodeRecord {
            claim: nervix_models::NodeCapabilityRecord {
                operational: StdArc::new(nervix_models::NodeOperationalCapabilities::default()),
                identity: cluster.local_node_identity().await,
                capabilities: nervix_models::NodeCapabilities {
                    runtime: nervix_models::DataPlaneSettings::default().capabilities(),
                    shutdown: nervix_models::ShutdownSettings::default().capabilities(),
                    interconnect: nervix_interconnect::TransportSettings::default().capabilities(),
                    dns: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .dns,
                    node_database: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .node_database,
                    consensus_database: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .consensus_database,
                    consensus: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .consensus,
                    engines: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_engine_capabilities(),
                    connector_host: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_connector_host_capabilities(),
                    membership: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_membership_capabilities(),
                    cpu_permits: nervix_models::CpuPermitCapabilities {
                        data_path: std::num::NonZeroU64::MIN,
                        password: std::num::NonZeroU64::MIN,
                        control: std::num::NonZeroU64::MIN,
                    },
                    data_memory: nervix_models::DataMemoryCapabilities {
                        data: data_memory,
                        completion_extra: std::num::NonZeroU64::MIN,
                        transfer_extra: std::num::NonZeroU64::MIN,
                        emitting_extra: std::num::NonZeroU64::MIN,
                        quiesce_extra: std::num::NonZeroU64::MIN,
                    },
                    listeners: crate::application::listener_settings::ListenerSettings::default()
                        .bounds(),
                    cpu_count: Some(std::num::NonZeroU64::MIN),
                    memory_bytes: Some(std::num::NonZeroU64::MIN),
                    host_memory_bytes: None,
                    database_volume_bytes: 1 << 40,
                    receive: interconnect.local_receive_bounds(),
                },
            },
            properties: nervix_models::NodeProperties {
                architecture: nervix_models::PropertyText::new(std::env::consts::ARCH)
                    .assured("a target architecture's name is short printable text"),
                cpu_model: nervix_models::Detected::Undetected(
                    nervix_models::UndetectedReason::NotReported,
                ),
                gpus: nervix_models::GpuInventory::Undetected(
                    nervix_models::UndetectedReason::LibraryUnavailable,
                ),
                onnx: nervix_models::OnnxRuntime {
                    version: nervix_models::Detected::Undetected(
                        nervix_models::UndetectedReason::NotReported,
                    ),
                    providers: nervix_models::Detected::Undetected(
                        nervix_models::UndetectedReason::NotReported,
                    ),
                    cuda: nervix_models::CudaProviderRegistration::NotInLibrary,
                },
            },
            tags: nervix_models::NodeTags::default(),
        })
        .await
        .assured("the admitted fixture run commits its node record");
    let service = test_session_service(
        cluster,
        &consensus,
        registry.clone(),
        StdArc::new(
            ResourceStore::open(path.join("resources"), runtime.executor().clone())
                .expect("resource store should open"),
        ),
        interconnect,
        application_progress.clone(),
        runtime,
    );
    // The fixture's node leads its one-voter cluster and has applied all it committed, so it
    // publishes the registry view of that state, as runtime admission does at a node's first
    // installation; a read before the test's first change would otherwise wait for one. It does
    // not spawn the full leader scheduling loop, so spawn a lightweight admission-decision watcher
    // that answers any pending `RequestRunAdmission` through the production reconciler.
    let observer = consensus.observer();
    let parameters = observer
        .cluster_parameters()
        .assured("the fixture committed its initial parameter record before building its service");
    service
        .inner
        .runtime_admission
        .install_registry_view(&observer.current_runtime_state().await, &parameters)
        .await
        .assured("the fixture's committed state holds no Models that fail to build");
    let admission_service = service.clone();
    service.inner.service_tasks.spawn(async move {
        let mut placement = admission_service
            .inner
            .consensus
            .subscribe_placement_inputs();
        loop {
            nervix_primitives::task::consume_budget().await;
            drop(placement.borrow_and_update());
            if !admission_service
                .inner
                .consensus
                .pending_run_admissions()
                .is_empty()
                && let Ok(automatic_schedule_input) = admission_service
                    .inner
                    .consensus
                    .automatic_schedule_input()
                    .await
            {
                let run_evidence = admission_service.run_evidence().await;
                let member_runs = super::member_runs::MemberRuns::of(
                    automatic_schedule_input.topology(),
                    &run_evidence,
                );
                let publication = super::automatic_schedule::AutomaticSchedulePublication {
                    committed: &automatic_schedule_input,
                    member_runs: &member_runs,
                };
                let _ = admission_service
                    .reconcile_run_admission_decisions(&publication)
                    .await;
            }
            if placement.changed().await.is_err() {
                break;
            }
        }
    });
    // The node's authoritative writer: the service's barriers read this incarnation's applied
    // revision from its progress record.
    service
        .inner
        .service_tasks
        .spawn(super::completion::record_authoritative_progress(
            application_progress,
            consensus.observer(),
            CancellationToken::new(),
        ));
    service
        .inner
        .service_tasks
        .spawn(super::session::leadership::observe_leadership(
            service.inner.leadership.clone(),
            consensus.proposer(),
            service.inner.cluster.clone(),
        ));
    (
        TestService {
            service,
            registry,
            path,
        },
        consensus,
    )
}

pub(in crate::application) async fn suggestion_values(
    service: &SessionServiceImpl,
    subscriptions: &SessionSubscriptions,
    input: &str,
) -> Vec<String> {
    let request = SuggestRequest::new(input.to_string(), input.len(), Some(named("default")))
        .assured("the end of the input is a character boundary");
    let outcome = service
        .process_suggest(request, &subscriptions.view())
        .await;
    outcome
        .suggestions
        .into_iter()
        .map(|suggestion| suggestion.value)
        .collect()
}

pub(in crate::application) async fn queue_in_transaction(
    service: &SessionServiceImpl,
    subscriptions: &mut SessionSubscriptions,
    query: &str,
) {
    let expected_transaction_position = match subscriptions.transaction_id() {
        Some(transaction_id) => {
            let transaction = service
                .inner
                .consensus
                .current_transaction(transaction_id)
                .await;
            transaction
                .map(|transaction| TransactionPosition::new(transaction.pending_statement_count()))
        }
        None => None,
    };
    let request = CommandRequest {
        expected_transaction_position,
        ..test_command_request(query, "default")
    };
    let result = service.test_command(request, subscriptions).await;
    assert!(
        result.succeeded(),
        "queueing {query:?} should succeed: {result:?}"
    );
}

/// A shutdown timeout no model execution outlives, so a deadline measured from a stop request never
/// passes while a model runs.
#[cfg(feature = "shuttle")]
pub(in crate::application) const FAR_FUTURE_SHUTDOWN_TIMEOUT: Duration =
    Duration::from_secs(24 * 60 * 60);

/// Moves `shutdown` through its phases in the order the composition root does once a stop has been
/// requested, and returns that request. Every phase finishes as soon as it begins, so a model
/// interleaves the phase transitions alone.
#[cfg(feature = "shuttle")]
pub(in crate::application) async fn shut_down_in_phase_order(
    shutdown: ShutdownCoordinator,
) -> ShutdownRequest {
    let request = shutdown.requested().await;
    shutdown.stop_admission();
    shutdown.begin_save(ShutdownPhaseOutcome::Completed);
    shutdown.begin_moves(ShutdownPhaseOutcome::Completed);
    shutdown.begin_terminal_teardown(ShutdownMoveOutcome::NowhereToMove);
    for step in [
        TerminalTeardownStep::ServiceTasks,
        TerminalTeardownStep::Installations,
        TerminalTeardownStep::Runtime,
        TerminalTeardownStep::FailureDetection,
        TerminalTeardownStep::Consensus,
        TerminalTeardownStep::Membership,
        TerminalTeardownStep::Interconnect,
        TerminalTeardownStep::Storage,
    ] {
        shutdown.enter_teardown_step(step);
    }
    shutdown.finish(ShutdownPhaseOutcome::Completed);
    request
}
