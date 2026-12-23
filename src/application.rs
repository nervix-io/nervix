//! The control plane and the edges it is reached through.
//!
//! Layer: control plane and edges.
//!
//! - **Owns.** The session service, transaction lifecycle, domain lifecycle commands, users and
//!   authentication, resource upload and replication, subscription management, the domain clock,
//!   leader-side coordination, and the listeners for HTTP endpoints, the authenticated
//!   interconnect, metrics and the console.
//! - **Depends on.** The registry for decisions, the runtime for execution, consensus and the
//!   interconnect for cluster state, the proto wire types, and the language layer: this module is
//!   the session adapter and the one place in the server that may name the parser.
//! - **Must not know.** Connector internals, VM IR, Arrow batches or branch-local runtime state. It
//!   commands the data plane and reads what the data plane reports.
//!
//! This module breaks its own contract: it is a single file in which one `SessionServiceImpl` is at
//! once the gRPC adapter, the transaction manager, the leader-side scheduler, the describe fan-out,
//! the domain-clock owner, the subscription manager, the resource uploader and four HTTP servers.
//! Separating the use cases from the adapters is a later move; every piece it is split into
//! inherits the contract above.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "the server session adapter owns its permitted parser dependency"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "session, transaction, authentication and resource operations belong to the \
                  control plane and its edges"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use admitted_connection::AdmittingListener;
use ahash::{HashMap, HashMapExt, HashSet, RandomState};
use authentication::{AuthenticationSalts, prepare_user_record};
use automatic_schedule::AutomaticSchedulePublication;
use background_task::{
    await_background_task_shutdown, join_public_listeners, request_shutdown_on_completion,
    request_shutdown_on_return,
};
use clap::Parser;
use clap_complete::Shell;
#[cfg(feature = "deloxide")]
pub use cli::DiagnosticArgs;
pub use cli::{
    Args, CapacityArgs, Command, ConsensusArgs, ExecutionArgs, MembershipArgs, MemoryPressureArgs,
    NODE_TAGS_OPTION, NodeArgs, ResourceArgs, RuntimeArgs, SchedulingArgs, SettingOverride,
    SettingsArgs, ShutdownArgs, TransactionArgs,
};
pub use cli_values::{HumanBytes, HumanDuration, InternalTransportMode, RefusedCliValue};
#[cfg(test)]
use cli_values::{parse_human_bytes, parse_human_duration, parse_trace_sample_ratio};
use client_consumers::ClientConsumerRouter;
use client_endpoint_availability::ClientEndpointAvailability;
use client_producers::ClientProducerRouter;
use domain_clock::{
    DomainClockAttachmentSenders, DomainClockRetirements, DomainClockTask,
    reconcile_domain_clock_tasks, run_domain_clock_authority_reconciliation,
};
use error_stack::{Report, ResultExt};
use failure_detection::FailureDetection;
use futures_util::{future::join_all, stream};
use http_endpoint::{serve_http, serve_https};
use interconnect_relay::InterconnectRelayPayloadLane;
use member_runs::MemberRuns;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::NoticeKind;
use nervix_consensus::{ConsensusSettings, TransactionState};
use nervix_interconnect::{
    ActivateOwnershipHandoffStateRequest as RemoteActivateOwnershipHandoffStateRequest,
    ApplicationHealthProbe,
    CaptureOwnershipHandoffStateRequest as RemoteCaptureOwnershipHandoffStateRequest,
    ConfirmOwnershipHandoffStateRequest as RemoteConfirmOwnershipHandoffStateRequest,
    ControlEnvelope, DataflowNodeStatusRequest as RemoteDataflowNodeStatusRequest,
    DataflowNodeStatusResponse as RemoteDataflowNodeStatusResponse,
    DescribeHeldMemoryRequest as RemoteDescribeHeldMemoryRequest,
    DescribeIngestorRequest as RemoteDescribeIngestorRequest,
    DescribeLookupRequest as RemoteDescribeLookupRequest,
    DescribeLookupResponse as RemoteDescribeLookupResponse,
    DescribeMetricsRequest as RemoteDescribeMetricsRequest,
    DescribeMetricsResponse as RemoteDescribeMetricsResponse,
    DescribeRelayRequest as RemoteDescribeRelayRequest,
    DescribeRelayResponse as RemoteDescribeRelayResponse, DiscardForcedOwnershipRecoveryRequest,
    DiscardOwnershipHandoffStateRequest as RemoteDiscardOwnershipHandoffStateRequest,
    DomainClockProgressRequest as RemoteDomainClockProgressRequest,
    EntityGateReleaseRequest as RemoteEntityGateReleaseRequest,
    EntityGateReleaseResponse as RemoteEntityGateReleaseResponse,
    EntityGateRequest as RemoteEntityGateRequest, EntityGateResponse as RemoteEntityGateResponse,
    Envelope, LookupRequest as RemoteLookupRequest, LookupResponse as RemoteLookupResponse,
    OwnershipHandoffFailure, PeerResolver,
    PrepareForcedOwnershipRecoveryRequest as RemotePrepareForcedOwnershipRecoveryRequest,
    RemoteOperationFailure, RemoteOperationSubject, RuntimeErrorEvent as RemoteRuntimeErrorEvent,
    StreamHandlerError, StreamingResponse,
    SubscriptionInterestVisibilityRequest as RemoteSubscriptionInterestVisibilityRequest,
    SubscriptionInterestVisibilityResponse as RemoteSubscriptionInterestVisibilityResponse,
    Transport, TransportIdentity,
};
use nervix_models::{DomainName, DomainStatus, ModelKind, NodeEndpoint, NodeServiceUrl, UserName};
use nervix_primitives::{
    collections::DashMap,
    net::TcpListener,
    sync::{StdArc, broadcast, watch},
    time::sleep,
};
use node_loss::NodeLossJudge;
use observability_http::serve_observability_http;
use partition_topology::run_partition_topology_watchers;
use public_listener::PublicListener;
use session::grpc::SessionGrpcService;
pub use session_service::SessionServiceImpl;
use session_service::{ApplicationBound, SessionEvents, SessionServiceInner};
use shutdown::PublicListenerKind;
use startup::ApplicationStartup;
use subscription::{SubscriptionInterests, SubscriptionSampler};
use tls::{
    HttpsListenerCertificates, InterconnectCredentials, InterconnectTlsPaths, ListenerCertificates,
};
use web_console::{serve_web_console_http, serve_web_console_https, web_console_advertise_url};

use crate::{
    metrics::NodeObservations,
    registry::Registry,
    resource_interconnect::{
        FetchResourceArchive, PublishResourceReplica, ResourceInterconnectError,
    },
    runtime::{DescribeStateSnapshot, FetchStateSnapshot},
};

mod admitted_connection;
mod authentication;
mod automatic_schedule;
mod background_task;
mod backup;
mod branch_ownership;
mod cli;
#[cfg(not(feature = "turmoil"))]
mod cli_completions;
mod cli_values;
mod client_consumers;
mod client_description;
mod client_endpoint_availability;
mod client_link_bounds;
mod client_producers;
mod client_traffic;
mod cluster_description;
mod cluster_identity;
mod cluster_inspection;
mod cluster_parameters;
mod cluster_status;
mod command_execution;
mod command_result;
mod completion;
mod configured_choices;
mod continuation_secret;
mod describe_output;
mod domain_clock;
mod domain_lifecycle;
mod domain_start;
mod domain_stop;
mod entity_drop;
mod entity_gate;
mod entity_labels;
mod error;
mod failure_detection;
#[cfg(all(
    feature = "testing",
    not(any(feature = "shuttle", feature = "turmoil"))
))]
mod fatal_shutdown_testing;
mod gossip_supervision;
mod held_memory;
mod http_endpoint;
mod interconnect_relay;
mod join_supervision;
mod leader_redirect;
mod license_description;
pub mod licensing;
mod maintenance;
mod member_probes;
mod member_runs;
mod membership_reconciliation;
mod model_mutation;
mod model_validation;
mod node_detection;
mod node_identity;
mod node_initialization;
mod node_inspection;
mod node_loss;
mod node_records;
mod node_settings;
mod observability_http;
mod observation;
mod operation;
mod ownership_handoff;
mod ownership_hold;
mod partition_transition;
mod placement_groups;
mod preflight;
pub use nervix_execution::{
    RuntimeThreadOverrides, RuntimeThreadSettings, RuntimeThreadStackSize, RuntimeWorkerThreads,
};
#[cfg(not(feature = "turmoil"))]
mod process;
#[cfg(not(feature = "turmoil"))]
mod process_exit;
#[cfg(not(feature = "turmoil"))]
mod process_signals;
#[cfg(not(feature = "turmoil"))]
pub use process::run_cli;
#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
pub use process::run_server_process;
mod listener_capacity;
mod listener_input;
mod listener_io;
mod listener_settings;
#[cfg(all(
    feature = "testing",
    not(any(feature = "shuttle", feature = "turmoil"))
))]
mod local_database_testing;
mod local_databases;
mod partition_topology;
pub use listener_settings::{ListenerOverrides, ListenerSettings, ListenerSettingsError};
mod node_file_reload;
mod node_rule_observation;
mod public_listener;
#[cfg(all(
    feature = "testing",
    not(any(feature = "shuttle", feature = "turmoil"))
))]
mod registry_view_hold_testing;
mod relocation;
mod resource;
mod restore;
mod runtime_admission;
mod runtime_reconciliation;
mod schedule_planning;
mod scheduling;
mod service_tasks;
mod session;
mod start_placement;
#[cfg(test)]
pub(crate) use session::{ClockDeliveryOrder, NextClockFrame};
mod mqtt_session_retirement;
mod session_service;
mod shutdown;
mod startup;
mod state_replication_requests;
mod statement_grammar;
mod statement_routing;
mod storage_keys;
mod subscription;
mod teardown_report;
#[cfg(test)]
pub(crate) mod test_fixtures;
mod tls;
mod tracing_setup;
mod transaction;
mod wasm_state_recovery;
mod wasm_state_reset;
mod web_console;

pub use command_execution::{
    CommandExecutionCapacity, CommandExecutionPolicy, CommandRetryValidity,
};
use join_supervision::{JoinStanding, JoinSupervision};
use nervix_primitives::sync::Arc;
pub use node_detection::NodeDetection;
pub use node_file_reload::{FileReloadRequests, ReloadParticipant, ReloadRequest, ReloadVerdict};
use node_file_reload::{NodeFileReload, ReloadParticipants};
pub use node_identity::{GrpcTransport, NodeIdentity};
pub use node_settings::NodeSettings;
use preflight::{Preflight, PreflightOutcome};
pub use scheduling::{ReplicaCount, SchedulingSettings};
use service_tasks::ServiceTasks;
pub use shutdown::{
    ShutdownCoordinator, ShutdownDeadline, ShutdownMoveOutcome, ShutdownOutcome, ShutdownPhase,
    ShutdownPhaseOutcome, ShutdownProgress, ShutdownRequest, ShutdownRequestOutcome,
    ShutdownSettings, ShutdownTimeout, TerminalTeardownStep,
};
pub use storage_keys::StorageKeySource;
use teardown_report::TerminalTeardownReport;
use tracing::{Instrument as _, debug, error, info, warn};
pub use transaction::{
    TransactionBounds, TransactionIdleTimeout, TransactionLimits, TransactionMaxOpen,
    TransactionMaxSourceBytes, TransactionMaxStatements, TransactionTombstoneRetention,
};
use typed_builder::TypedBuilder;

use crate::{
    ConfiguredFaultInjection, cluster,
    memory_pressure::MemoryPressureController,
    resource::ResourceStore,
    runtime::{
        EntityGateLease, OwnershipHandoffError, OwnershipHandoffResult, Runtime,
        RuntimeEnvironment, RuntimeEvent,
    },
    task_shutdown::JoinShutdown as _,
};

/// One node: who it is and where it is reached, the settings it runs with, where its properties
/// come from, and the shutdown it stops within.
#[derive(Debug, Clone, TypedBuilder)]
pub struct Application {
    pub identity: NodeIdentity,
    #[builder(default)]
    pub settings: NodeSettings,
    /// Detects the node's properties from its host unless the composition root supplies them.
    #[builder(default)]
    pub detection: NodeDetection,
    #[builder(default)]
    pub cpu_detection: crate::capacity::CpuDetection,
    #[builder(default)]
    #[doc(hidden)]
    pub fault_injection: ConfiguredFaultInjection,
    #[builder(default)]
    #[doc(hidden)]
    pub licensing_test_support: licensing::ConfiguredLicensingTestSupport,
    /// Bound by the shutdown settings so the coordinator and capability record agree.
    #[builder(
        default = ShutdownCoordinator::from_settings(settings.shutdown),
        setter(skip)
    )]
    pub shutdown: ShutdownCoordinator,
    /// Where the node is asked to reload its files: by SIGHUP in a server process, or directly by
    /// the owner of an in-process node. A request made before the node serves requests is held.
    #[builder(default, setter(skip))]
    pub file_reloads: FileReloadRequests,
}

/// The scenario-owned entropy streams for one incarnation of a simulated Nervix node.
#[cfg(feature = "turmoil")]
pub struct SimulationSeeds {
    /// Transport process identity, relay grant identities and retry jitter.
    pub transport: nervix_interconnect::TransportEntropy,
    /// Raft elections and runtime jobs spawned by consensus.
    pub consensus: u64,
    /// The peers and updates selected by the gossip server.
    pub gossip: u64,
}

impl Application {
    #[cfg(not(feature = "turmoil"))]
    pub async fn run(self) -> Result<(), Report<AppError>> {
        self.run_with_tracing(None, None).await
    }

    /// Start the production composition on the current simulated host.
    #[cfg(feature = "turmoil")]
    pub async fn run(self, seeds: SimulationSeeds) -> Result<(), Report<AppError>> {
        self.run_with_tracing(None, None, seeds).await
    }

    async fn run_with_tracing(
        self,
        tracing: Option<&TracingGuard>,
        protected_blocking: Option<nervix_execution::BlockingRuntime>,
        #[cfg(feature = "turmoil")] simulation: SimulationSeeds,
    ) -> Result<(), Report<AppError>> {
        let addr = self.identity.addr;
        let grpc_mode = self.identity.grpc_transport.mode();
        let grpc_listen_addr = match &self.identity.grpc_transport {
            GrpcTransport::Http => addr,
            GrpcTransport::Https { listen_addr, .. } => *listen_addr,
        };
        let http_listen_addr = self.identity.http_listen_addr;
        let https_listen_addr = self.identity.https_listen_addr;
        let observability_listen_addr = self.identity.observability_listen_addr;
        let web_console_listen_addr = self.identity.web_console_listen_addr;
        let web_console_https_listen_addr = self.identity.web_console_https_listen_addr;
        let web_console_advertise_url = web_console_advertise_url(
            self.identity.web_console_advertise_addr.clone(),
            web_console_listen_addr,
            web_console_https_listen_addr,
        )
        .change_context(AppError::BuildConsoleAdvertiseUrl)?;
        let graceful_shutdown_drain = self.fault_injection.runs_shutdown_drain();
        let cluster_id = self.identity.cluster_id.clone();
        let node_id = self.identity.node_id.clone();
        let node_tags = self.identity.tags.clone();
        let grpc_advertise_addr = match &self.identity.grpc_transport {
            GrpcTransport::Http => self.identity.grpc_advertise_addr.clone(),
            GrpcTransport::Https { advertise_addr, .. } => advertise_addr.clone(),
        };
        let grpc_advertise_url = NodeServiceUrl::new(grpc_mode.scheme(), &grpc_advertise_addr)
            .change_context(AppError::BuildClientAdvertiseUrl)?;
        let interconnect_listen_addr = self.identity.interconnect_listen_addr;
        let interconnect_advertise_addr = self.identity.interconnect_advertise_addr.clone();
        let interconnect_tls_paths = InterconnectTlsPaths {
            ca: self.identity.interconnect_tls_ca.clone(),
            certificate: self.identity.interconnect_tls_cert.clone(),
            private_key: self.identity.interconnect_tls_key.clone(),
        };
        let allow_bootstrap = self.identity.allow_bootstrap;
        let cluster_bootstrap_host = self.identity.cluster_bootstrap_host.clone();
        let default_user = self.identity.default_user.clone();
        let init_default_user_password = self.identity.init_default_user_password.clone();
        let storage_key_source = self.identity.storage_keys.clone();
        let settings = self.settings;
        let parameter_seeds = settings
            .bootstrap_parameters()
            .change_context(AppError::InvalidClusterParameters)?;
        if !allow_bootstrap
            && let Some(parameter) = settings.parameter_seeds.explicit_parameters().first()
        {
            return Err(Report::new(
                AppError::ClusterParameterSeedOnExistingCluster {
                    parameter: *parameter,
                },
            ));
        }
        let node_unavailability_timeout = settings.membership.node_unavailability_timeout();
        let raft_timings = settings.raft;
        let raft_retention = settings.raft_retention;
        let replica_count = settings.scheduling.replica_count();
        let mut runtime_settings = settings.runtime;
        let state_snapshot_interval = runtime_settings.state_snapshot_interval();
        let db_path = self.identity.db_path.clone();
        let temp_dir = self.identity.temp_dir.clone();
        let resource_store_limits = settings.resources.limits();
        let shutdown_coordinator = self.shutdown.clone();
        let shutdown = shutdown_coordinator.drain_support_token();
        let fault_injection = self.fault_injection.clone();
        let outward_tls = nervix_tls::OutwardTlsPolicy::default();
        let listener_certificates =
            ListenerCertificates::load(&self.identity, web_console_https_listen_addr, &outward_tls)
                .await?;
        let grpc_tls_server_config = listener_certificates.client_session_config;
        let web_console_tls_server_config = listener_certificates.web_console_config;
        let dns_configuration = self.identity.dns.clone();
        let preflight = Preflight {
            settings: &settings,
            db_path: &db_path,
            temp_dir: &temp_dir,
            dns: &dns_configuration,
            cpu_detection: self.cpu_detection,
            detection: &self.detection,
            shutdown: &shutdown_coordinator,
        }
        .run(protected_blocking)
        .instrument(tracing::info_span!("startup_preflight", node_id = %node_id))
        .await;
        let PreflightOutcome {
            executor,
            dns,
            memory,
            capabilities,
            data_plane,
            properties,
            peer_receive,
            client_links,
            memory_pressure,
            restore_staging_max_bytes,
        } = match preflight {
            Ok(outcome) => outcome,
            Err(error) => {
                error!(
                    error = format!("{error:#}"),
                    "the startup preflight refused this node"
                );
                return Err(error.change_context(AppError::Preflight));
            }
        };
        runtime_settings.data_plane = data_plane;
        let reload_resolver = dns.clone();
        let memory_pressure_controller = {
            let mapping_input = memory_pressure
                .config()
                .map(MemoryPressureController::new)
                .transpose();
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err({
                    error!(
                        error = format!("{error:#}"),
                        "failed to initialize memory pressure monitor"
                    );
                    error.change_context(AppError::InitMemoryPressureMonitor)
                }),
            }
        }?;
        let grpc_listener = TcpListener::bind(grpc_listen_addr)
            .await
            .change_context(AppError::BindGrpcListenAddress)?;
        let http_listener = TcpListener::bind(http_listen_addr)
            .await
            .change_context(AppError::BindHttpListenAddress)?;
        let https_listener = TcpListener::bind(https_listen_addr)
            .await
            .change_context(AppError::BindHttpsListenAddress)?;
        let observability_listener = TcpListener::bind(observability_listen_addr)
            .await
            .change_context(AppError::BindObservabilityListenAddress)?;
        let web_console_listener = TcpListener::bind(web_console_listen_addr)
            .await
            .change_context(AppError::BindWebConsoleListenAddress)?;
        let web_console_https_listener = match (
            web_console_https_listen_addr,
            web_console_tls_server_config.as_ref(),
        ) {
            (Some(addr), Some(_)) => Some(
                TcpListener::bind(addr)
                    .await
                    .change_context(AppError::BindWebConsoleHttpsListenAddress)?,
            ),
            _ => None,
        };
        let interconnect_tls_material = interconnect_tls_paths
            .read()
            .await
            .change_context(AppError::LoadInterconnectTls)?;
        let interconnect_tls_fingerprint = interconnect_tls_material.fingerprint();
        let interconnect_identity = TransportIdentity {
            cluster_id: cluster_id.clone(),
            node_id: node_id.clone(),
            advertised_host: interconnect_advertise_addr.host().to_string(),
            join_terms: settings.join_terms(),
        };
        let interconnect_tls = interconnect_tls_material
            .tls_bundle(&interconnect_identity)
            .change_context(AppError::LoadInterconnectTls)?;
        if let Some(tracing) = tracing {
            tracing.install_dns(&dns);
        }
        info!(
            dns_resolver_config = %dns_configuration.resolver_configuration.display(),
            dns_hosts_file = %dns_configuration.hosts_file.display(),
            dns_name_server = ?dns_configuration.name_servers,
            "loaded the name resolver configuration"
        );

        info!(
            client_session_grpc_server_transport_mode = grpc_mode.scheme(),
            client_session_grpc_server_listen_addr = %grpc_listen_addr,
            client_session_grpc_server_advertise_url = %grpc_advertise_url,
            endpoint_http_listen_addr = %http_listen_addr,
            endpoint_https_listen_addr = %https_listen_addr,
            observability_listen_addr = %observability_listen_addr,
            web_console_listen_addr = %web_console_listen_addr,
            interconnect_listen_addr = %interconnect_listen_addr,
            interconnect_advertise_addr = %interconnect_advertise_addr,
            allow_bootstrap,
            node_unavailability_timeout = ?node_unavailability_timeout,
            raft_heartbeat_interval = ?raft_timings.heartbeat_interval(),
            raft_election_timeout_min = ?raft_timings.election_timeout_min(),
            raft_election_timeout_max = ?raft_timings.election_timeout_max(),
            gossip_interval = ?settings.membership.gossip_interval(),
            clock_skew_tolerance = ?settings.membership.clock_skew_tolerance(),
            node_memory_limit = %memory,
            runtime_state_replica_count = replica_count,
            runtime_state_snapshot_interval = ?state_snapshot_interval,
            cluster_id,
            %node_id,
            cluster_bootstrap_host = cluster_bootstrap_host.as_deref().unwrap_or(""),
            node_data_directory = db_path.display().to_string(),
            node_temp_directory = temp_dir.display().to_string(),
            resource_max_archive_bytes = resource_store_limits.max_archive_bytes,
            resource_max_extracted_bytes = resource_store_limits.max_extracted_bytes,
            resource_max_file_count = resource_store_limits.max_file_count,
            storage_keys = %storage_key_source.described(),
            "starting nervix server"
        );

        // The first genuine failure of either local database stops this node at once.
        let local_databases = local_databases::LocalDatabaseHandles::of(&shutdown_coordinator);
        let db = ApplicationStartup::open_node_database(
            db_path.clone(),
            &executor,
            capabilities.node_database,
            local_databases.node.clone(),
        )
        .await?;
        // Every file the node owns runs its storage operations through this one handle, so a fault
        // of the node's own storage reaches the node's fatal decision from any owner.
        let node_files = shutdown_coordinator.node_files();
        let runtime = {
            let mapping_input = Runtime::with_environment(
                RuntimeEnvironment {
                    executor,
                    outward_tls: outward_tls.clone(),
                    dns: Some(dns.clone()),
                    db: Some(db.clone()),
                    database_failures: local_databases.node.clone(),
                    restore_staging_max_bytes,
                    fault_injection: fault_injection.clone(),
                    temp_dir: temp_dir.clone(),
                    node_files: node_files.clone(),
                    listener_accept_retry_delay: settings.listeners.accept_retry_delay,
                },
                runtime_settings,
            );
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err({
                    error!(
                        error = format!("{error:#}"),
                        "failed to initialize runtime persistence"
                    );
                    error.change_context(AppError::OpenRuntimeState)
                }),
            }
        }?;
        let resource_store = StdArc::new({
            let mapping_input = ResourceStore::open_for_node(
                db_path.join("resources"),
                runtime.executor().clone(),
                resource_store_limits,
                node_files.clone(),
            );
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(err) => Err({
                    error!(db_path = db_path.display().to_string(), error = %format_args!("{err:#}"), "failed to open resource store");
                    Report::new(AppError::OpenResourceStore)
                }),
            }
        }?);
        {
            let mapping_input = resource_store.cleanup_abandoned_staging().await;
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(err) => Err({
                    error!(db_path = db_path.display().to_string(), error = %format_args!("{err:#}"), "failed to clean resource staging paths");
                    Report::new(AppError::OpenResourceStore)
                }),
            }
        }?;
        let mut startup = ApplicationStartup {
            db,
            consensus_path: ApplicationStartup::consensus_database_path(&db_path),
            resource_store,
            runtime,
            consensus: None,
            interconnect: None,
            task_grace_period: settings.shutdown.task_grace_period(),
            fault_injection: fault_injection.clone(),
        };
        startup
            .runtime
            .attach_resource_store(startup.resource_store.clone());
        info!(
            runtime_state_store_enabled = startup.runtime.has_state_store(),
            runtime_state_snapshot_interval = ?startup.runtime.state_snapshot_interval(),
            "initialized runtime persistence"
        );

        let interconnect_result = Transport::bind(
            interconnect_listen_addr,
            interconnect_identity.clone(),
            interconnect_tls,
            nervix_interconnect::TransportOptions {
                accept_retry_delay: settings.listeners.accept_retry_delay,
                #[cfg(feature = "turmoil")]
                entropy: simulation.transport,
                ..settings.interconnect.options(Some(peer_receive))
            },
            startup.runtime.executor().clone(),
            PeerResolver::new(dns),
        )
        .await
        .change_context(AppError::StartInterconnect);
        let (interconnect, interconnect_rx) = match interconnect_result {
            Ok(interconnect) => interconnect,
            Err(error) => {
                startup.terminate().await;
                return Err(error);
            }
        };
        startup.interconnect = Some(interconnect.clone());
        #[cfg(feature = "turmoil")]
        let _host_registrations = interconnect.bind_to_simulated_host();

        let consensus_settings = ConsensusSettings {
            #[cfg(feature = "turmoil")]
            simulation_seed: simulation.consensus,
            licensing: self.licensing_test_support.environment(),
            cluster_name: cluster_id.clone(),
            node_id: node_id.clone(),
            interconnect_advertise_addr: interconnect_advertise_addr.clone(),
            interconnect: interconnect.clone(),
            executor: startup.runtime.executor().clone(),
            raft_timings,
            raft_retention,
            operations: settings.consensus_operations,
            database: capabilities.consensus_database,
            database_failures: local_databases.consensus.clone(),
            largest_membership: cluster::largest_membership(&fault_injection),
        };
        let consensus_result = startup.open_consensus(consensus_settings).await;
        let consensus = match consensus_result {
            Ok(consensus) => consensus,
            Err(error) => {
                startup.terminate().await;
                return Err(error);
            }
        };
        if allow_bootstrap
            && consensus.observer().cluster_parameters().is_none()
            && let Err(error) = preflight::validate_selected_policy(
                &parameter_seeds,
                &node_id,
                &capabilities,
                &settings.operational,
                &db_path,
            )
        {
            startup.consensus = Some(consensus);
            startup.terminate().await;
            return Err(error.change_context(AppError::Preflight));
        }
        if consensus.observer().cluster_parameters().is_some()
            && let Some(parameter) = settings.parameter_seeds.explicit_parameters().first()
        {
            startup.consensus = Some(consensus);
            startup.terminate().await;
            return Err(Report::new(
                AppError::ClusterParameterSeedOnExistingCluster {
                    parameter: *parameter,
                },
            ));
        }
        let recovered_members = consensus.observer().stored_membership_nodes();
        startup.consensus = Some(consensus);
        let join_standing = if recovered_members.contains_key(&node_id) {
            JoinStanding::RecoveredMember
        } else {
            JoinStanding::Newcomer
        };
        let mut recovered_endpoints = BTreeMap::new();
        for (member, address) in recovered_members {
            if member == node_id {
                continue;
            }
            let endpoint = match address.parse::<NodeEndpoint>() {
                Ok(endpoint) => endpoint,
                Err(error) => {
                    let report = Report::new(error)
                        .change_context(AppError::StartCluster)
                        .attach_printable(format!("persisted Raft endpoint for node '{member}'"));
                    startup.terminate().await;
                    return Err(report);
                }
            };
            recovered_endpoints.insert(member, endpoint);
        }
        let has_bootstrap_candidates =
            cluster_bootstrap_host.is_some() || !recovered_endpoints.is_empty();
        let cluster_result = cluster::start_cluster(cluster::ClusterSettings {
            #[cfg(feature = "turmoil")]
            gossip_seed: simulation.gossip,
            cluster_id,
            node_id: node_id.clone(),
            grpc_listen_addr,
            client_advertise_url: grpc_advertise_url.clone(),
            console_advertise_url: web_console_advertise_url.clone(),
            interconnect_advertise_addr,
            bootstrap_host: cluster_bootstrap_host.clone(),
            recovered_members: recovered_endpoints,
            interconnect: interconnect.clone(),
            membership: settings.membership,
            session_notice_capacity: settings.operational.session.notice_capacity(),
            prerequisites: interconnect.local_prerequisites(),
            fault_injection: fault_injection.clone(),
        })
        .await
        .change_context(AppError::StartCluster);
        let cluster = match cluster_result {
            Ok(cluster) => cluster,
            Err(error) => {
                startup.terminate().await;
                return Err(error);
            }
        };
        let cluster = Arc::new(cluster);
        #[cfg(feature = "testing")]
        fault_injection.register_admission_gossip(node_id.clone(), &cluster);
        let gossip_shutdown = cluster.gossip_shutdown_token();
        let _gossip_shutdown_on_return = gossip_shutdown.clone().drop_guard();
        let gossip_end = cluster.gossip_server_end();
        #[cfg(all(
            feature = "testing",
            not(any(feature = "shuttle", feature = "turmoil"))
        ))]
        let gossip_end = fatal_shutdown_testing::gossip_service(gossip_end, cluster.clone());
        let gossip_watch =
            gossip_supervision::spawn(gossip_end, gossip_shutdown, shutdown_coordinator.clone());
        let local_health_identity = cluster.local_node_identity().await;
        let application_progress =
            completion::ApplicationProgressState::new(local_health_identity.clone());
        let completion_exchanges = completion::CompletionExchanges::new();
        let (domain_clock_attachments, mut clock_attachment_installation) =
            domain_clock::DomainClockAttachments::new(application_progress.identity());
        #[cfg(feature = "testing")]
        let health_fault_injection = fault_injection.clone();
        let health_handler = interconnect.register_handler::<ApplicationHealthProbe, _, _>({
            move |context, _request| {
                let local_health_identity = local_health_identity.clone();
                #[cfg(feature = "testing")]
                let health_fault_injection = health_fault_injection.clone();
                async move {
                    #[cfg(feature = "testing")]
                    health_fault_injection
                        .pause_health_response_if_armed(
                            context.peer_node_id(),
                            local_health_identity.node_id(),
                        )
                        .await;
                    #[cfg(not(feature = "testing"))]
                    drop(context);
                    #[cfg(feature = "testing")]
                    let local_health_identity = health_fault_injection
                        .health_response_identity(context.peer_node_id(), local_health_identity);
                    local_health_identity
                }
            }
        });
        let startup = startup
            .require_handler_registration(&cluster, health_handler)
            .await?;
        let application_revision_handler = completion::register_application_revision_handler(
            application_progress.clone(),
            &interconnect,
            #[cfg(feature = "testing")]
            fault_injection.clone(),
        );
        let startup = startup
            .require_handler_registration(&cluster, application_revision_handler)
            .await?;
        let completion_peers_handler = completion::register_completion_peers_handler(
            cluster.clone(),
            startup
                .consensus
                .as_ref()
                .verified("startup assigns consensus before registering completion handlers")
                .observer(),
            application_progress.clone(),
            &interconnect,
        );
        let startup = startup
            .require_handler_registration(&cluster, completion_peers_handler)
            .await?;
        let progress_report_handler = completion::register_application_progress_report_handler(
            application_progress.clone(),
            cluster.clone(),
            startup
                .consensus
                .as_ref()
                .verified("startup assigns consensus before registering completion handlers")
                .observer(),
            &interconnect,
        );
        let startup = startup
            .require_handler_registration(&cluster, progress_report_handler)
            .await?;
        let clock_probe_handler = cluster::register_clock_probe_handler(&interconnect);
        let startup = startup
            .require_handler_registration(&cluster, clock_probe_handler)
            .await?;
        let ApplicationStartup {
            db,
            consensus_path: _,
            resource_store,
            runtime,
            consensus,
            interconnect,
            task_grace_period: _,
            fault_injection: _,
        } = startup;
        let consensus =
            consensus.verified("startup assigns this handle before it reaches this point");
        let interconnect =
            interconnect.verified("startup assigns this handle before it reaches this point");
        let licensing = crate::licensing::PolicyHandle::new(&consensus.observer());
        crate::licensing::metrics::register(
            &runtime.metrics(),
            licensing.clone(),
            consensus.observer(),
        );
        let mut interconnect_rx = interconnect_rx;
        let runtime_admission = Arc::new(runtime_admission::RuntimeAdmission::new(
            cluster.local_node_identity().await,
            settings
                .operational
                .control_plane
                .runtime_state_retry_interval(),
            // The registry holds no graph definition until this node installs its first admitted
            // revision, after it caught up with a majority.
            Arc::new(Registry::new()),
            fault_injection.clone(),
        ));
        runtime.attach_remote_dispatcher(cluster.clone(), interconnect.clone());
        let node_observations = NodeObservations::new(
            runtime.executor().clone(),
            runtime.state_memory_observations(),
            interconnect.clone(),
            consensus.observer(),
            cluster.prerequisites_view(),
        );
        runtime
            .metrics()
            .install_node_observations(node_observations.clone());
        let startup_delay = settings.membership.gossip_interval();
        runtime
            .metrics()
            .install_control_plane_cadences(&settings.operational.control_plane);
        let storage_keys = storage_keys::start(
            storage_key_source,
            &settings.operational.control_plane,
            &runtime.metrics(),
        )
        .await;
        #[cfg(feature = "testing")]
        fault_injection.observe_storage_keys(node_id.clone(), storage_keys.keys.clone());
        // Nothing on this node protects data with these keys yet; its metrics and its file reloads
        // keep the published provider observable and current until that consumer arrives.
        drop(storage_keys.keys);
        let scheduling_interval = settings.operational.control_plane.scheduling_interval();
        let health_interval = settings.operational.control_plane.health_probe_interval();
        let restore_staging_memory_retry = settings
            .operational
            .control_plane
            .restore_staging_memory_retry_interval();
        let mut background_tasks = Vec::new();
        // The node's failure detection, once initialization has started it: the one background task
        // that outlives the others, until the runtime has stopped.
        let mut failure_detection = None;
        background_tasks.push(nervix_primitives::task::spawn(
            licensing
                .clone()
                .follow(consensus.observer(), shutdown.clone()),
        ));
        background_tasks.push(node_records::spawn(
            consensus.proposer(),
            cluster.clone(),
            interconnect.clone(),
            node_records::LocalNodeFacts::new(
                capabilities,
                settings.operational,
                properties,
                node_tags,
            ),
            fault_injection.clone(),
            shutdown.clone(),
        ));
        let scheduler_delay_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            node_observations
                .sample_scheduler_delay(scheduler_delay_shutdown)
                .await;
        }));
        #[cfg(feature = "testing")]
        fault_injection.register_executor(node_id.clone(), runtime.executor().clone());
        #[cfg(feature = "testing")]
        let scheduler_mode = runtime.scheduler_mode();

        let cluster_for_reconcile = cluster.clone();
        #[cfg(feature = "testing")]
        let fault_injection_for_reconcile = fault_injection.clone();
        let consensus_for_reconcile = consensus.proposer();
        let runtime_admission_for_reconcile = runtime_admission.clone();
        let runtime_for_reconcile = runtime.clone();
        let reconcile_shutdown = shutdown.clone();
        let cluster_for_membership_reconcile = cluster.clone();
        let administrator_for_membership_reconcile = consensus.administrator();
        let proposer_for_parameter_seeding = consensus.proposer();
        let membership_reconcile_shutdown = shutdown.clone();
        let file_reload = NodeFileReload::new(
            node_id.clone(),
            ReloadParticipants {
                interconnect: InterconnectCredentials::new(
                    interconnect.clone(),
                    cluster.clone(),
                    interconnect_identity,
                    interconnect_tls_paths,
                    interconnect_tls_fingerprint,
                ),
                client_session: listener_certificates.client_session,
                web_console: listener_certificates.web_console,
                resolver: reload_resolver,
                storage_keys: storage_keys.reload,
            },
            &self.file_reloads,
            shutdown_coordinator.clone(),
        );
        background_tasks.push(nervix_primitives::task::spawn(file_reload.serve()));
        #[cfg(all(
            feature = "testing",
            not(any(feature = "shuttle", feature = "turmoil"))
        ))]
        if std::env::var_os("NERVIX_TEST_NODE_FILE_FAULT_TRIGGER").is_some() {
            let test_shutdown = shutdown.clone();
            let node_files = node_files.clone();
            background_tasks.push(nervix_primitives::task::spawn(async move {
                nervix_primitives::select! {
                    biased;
                    _ = test_shutdown.cancelled() => {},
                    () = fatal_shutdown_testing::fail_node_files_when_asked(node_files) => {},
                }
            }));
        }
        #[cfg(all(
            feature = "testing",
            not(any(feature = "shuttle", feature = "turmoil"))
        ))]
        if std::env::var_os("NERVIX_TEST_FATAL_IMMEDIATE_TRIGGER").is_some() {
            let test_shutdown = shutdown.clone();
            background_tasks.push(nervix_primitives::task::spawn(async move {
                nervix_primitives::select! {
                    biased;
                    _ = test_shutdown.cancelled() => {},
                    _ = fatal_shutdown_testing::report_immediate_failure() => {},
                }
            }));
        }
        #[cfg(all(
            feature = "testing",
            not(any(feature = "shuttle", feature = "turmoil"))
        ))]
        background_tasks.extend(local_database_testing::spawn_background_failure_if_asked(
            &shutdown, &db,
        ));
        // Armed before this node can begin its first installation, so the hold takes that
        // installation's registry view build.
        #[cfg(all(
            feature = "testing",
            not(any(feature = "shuttle", feature = "turmoil"))
        ))]
        background_tasks.extend(registry_view_hold_testing::spawn_if_asked(
            &fault_injection,
            &node_id,
            &shutdown,
        ));
        let (join_refusal_sender, join_refusal) = watch::channel(None);
        if has_bootstrap_candidates {
            let supervision = JoinSupervision {
                transport: interconnect.clone(),
                cluster: cluster.clone(),
                observer: consensus.observer(),
                local_node: node_id.clone(),
                standing: join_standing,
                clock_skew_tolerance: settings.membership.clock_skew_tolerance(),
            };
            background_tasks.push(nervix_primitives::task::spawn(supervision.supervise(
                shutdown.clone(),
                shutdown_coordinator.clone(),
                join_refusal_sender,
            )));
        }
        if let Some(controller) = memory_pressure_controller {
            let memory_runtime = runtime.clone();
            let memory_shutdown = shutdown.clone();
            background_tasks.push(nervix_primitives::task::spawn(async move {
                controller.run(memory_runtime, memory_shutdown).await;
            }));
        }
        let (membership_task, mut membership_failure) = membership_reconciliation::spawn(
            membership_reconciliation::MembershipReconciliation {
                cluster: cluster_for_membership_reconcile,
                administrator: administrator_for_membership_reconcile,
                proposer: proposer_for_parameter_seeding,
                shutdown: membership_reconcile_shutdown,
                allow_bootstrap,
                parameter_seeds,
                metrics: runtime.metrics(),
                fault: fault_injection.clone(),
            },
            shutdown_coordinator.clone(),
        );
        background_tasks.push(membership_task);
        let certificates = HttpsListenerCertificates::new(
            &resource_store,
            &fault_injection,
            &cluster,
            outward_tls.clone(),
        );
        let events = SessionEvents::new(settings.operational.session.notice_channel_capacity());
        let service = SessionServiceImpl {
            inner: Arc::new(SessionServiceInner {
                raft_timings,
                gossip_interval: settings.membership.gossip_interval(),
                operational: settings.operational,
                session_limits: nervix_client_wire::SessionLimits::from(
                    settings.operational.session.bounds(),
                ),
                cluster: cluster.clone(),
                consensus: consensus.proposer(),
                consensus_administrator: consensus.administrator(),
                resource_store,
                https_certificates: certificates,
                runtime: runtime.clone(),
                licensing,
                licensing_requests: licensing::LicensingRequests::default(),
                licensing_test_support: self.licensing_test_support.clone(),
                runtime_admission: runtime_admission.clone(),
                initialization: Arc::new(node_initialization::NodeInitialization::default()),
                admission_shutdown: shutdown_coordinator.admission_token(),
                drain_support_shutdown: shutdown.clone(),
                events: events.clone(),
                leadership: session::leadership::LeadershipPublication::new(),
                subscription_interests: SubscriptionInterests::new(
                    cluster.clone(),
                    runtime.metrics(),
                ),
                subscription_sampler: SubscriptionSampler::default(),
                interconnect: interconnect.clone(),
                drain_peers: Default::default(),
                completion_exchanges: completion_exchanges.clone(),
                application_progress: application_progress.clone(),
                domain_clock_attachments,
                client_producers: ClientProducerRouter::new(
                    runtime.clone(),
                    interconnect.clone(),
                    consensus.proposer().local_node_id().clone(),
                    settings.operational.links,
                    client_links,
                ),
                client_consumers: ClientConsumerRouter::new(
                    runtime.clone(),
                    interconnect.clone(),
                    consensus.proposer().local_node_id().clone(),
                    settings.operational.links,
                    client_links,
                ),
                client_endpoint_availability: ClientEndpointAvailability::new(
                    runtime.clone(),
                    interconnect.clone(),
                    consensus.proposer().local_node_id().clone(),
                ),
                service_tasks: ServiceTasks::default(),
                authentication_pacing: SessionServiceImpl::new_authentication_pacing(
                    &settings.operational.control_plane,
                ),
                authentication_salts: AuthenticationSalts::generate(),
                traffic: client_traffic::ClientTraffic::new(runtime.metrics().client_traffic()),
                transaction_bindings: DashMap::with_hasher(RandomState::new()),
                command_executions: Default::default(),
                domain_stops: Default::default(),
                transaction_executions: DashMap::with_hasher(RandomState::new()),
                transaction_recovery: transaction::TransactionRecovery::new(
                    settings
                        .operational
                        .control_plane
                        .transaction_recovery_concurrency(),
                ),
                ownership_handoff_operations: nervix_primitives::sync::Mutex::new(()),
                resource_upload_executions: Default::default(),
                resource_replication_executions: DashMap::with_hasher(RandomState::new()),
                retained_backups: Default::default(),
                captured_backup_sections: DashMap::with_hasher(RandomState::new()),
                backup_stage_additions: watch::channel(0).0,
                restored_state_uploads: DashMap::with_hasher(RandomState::new()),
                restore_archives: Default::default(),
                continuations: crate::state_inspection_cursor::ContinuationSeal::new(
                    consensus.proposer().local_node_id().clone(),
                ),
            }),
        };
        service
            .inner
            .service_tasks
            .spawn(session::leadership::observe_leadership(
                service.inner.leadership.clone(),
                consensus.proposer(),
                cluster.clone(),
            ));
        info!(
            client_session_grpc_server_listen_addr = %grpc_listen_addr,
            client_session_grpc_server_transport_mode = grpc_mode.scheme(),
            "the client-session gRPC server is listening"
        );
        info!(
            endpoint_http_listen_addr = %http_listen_addr,
            "the endpoints are listening over HTTP"
        );
        info!(
            endpoint_https_listen_addr = %https_listen_addr,
            "the endpoints are listening over HTTPS"
        );
        info!(
            observability_listen_addr = %observability_listen_addr,
            "the observability server is listening"
        );
        info!(
            web_console_listen_addr = %web_console_listen_addr,
            "the web console is listening over HTTP"
        );
        if let Some(addr) = web_console_https_listen_addr {
            info!(web_console_https_listen_addr = %addr, "the web console is listening over HTTPS");
        }

        let listener_shutdown = shutdown_coordinator.admission_token();
        let grpc_listener = PublicListener::new(
            grpc_listener,
            PublicListenerKind::Grpc,
            &fault_injection,
            settings.listeners,
        );
        let http_listener = PublicListener::new(
            http_listener,
            PublicListenerKind::Http,
            &fault_injection,
            settings.listeners,
        );
        let https_listener = PublicListener::new(
            https_listener,
            PublicListenerKind::Https,
            &fault_injection,
            settings.listeners,
        );
        let observability_listener = PublicListener::new(
            observability_listener,
            PublicListenerKind::Observability,
            &fault_injection,
            settings.listeners,
        );
        let web_console_listener = PublicListener::new(
            web_console_listener,
            PublicListenerKind::Console,
            &fault_injection,
            settings.listeners,
        );
        let web_console_https_listener = web_console_https_listener.map(|listener| {
            PublicListener::new(
                listener,
                PublicListenerKind::ConsoleTls,
                &fault_injection,
                settings.listeners,
            )
        });

        let grpc_service = service.clone();
        let grpc_shutdown = listener_shutdown.clone();
        let grpc_connections_cut = shutdown_coordinator.connections_cut_token();
        let api_server = async move {
            let mut builder = listener_io::grpc_builder(settings.listeners);
            if let Some(config) = grpc_tls_server_config {
                builder = builder
                    .tls_config(config)
                    .change_context(AppError::LoadGrpcTls)?;
            }
            #[cfg(feature = "turmoil")]
            let mut builder = builder.layer(tower::util::MapResponseLayer::new(
                listener_io::with_simulated_response_date::<tonic::body::Body>,
            ));
            // Closing admission stops this listener accepting and ends every call it carries, a
            // session's after its ending. The connections it accepted are cut only once
            // shutdown's grace period has passed, so a client that reads nothing holds the
            // server's graceful shutdown no longer than that.
            let grpc_incoming =
                AdmittingListener::new(grpc_listener, grpc_connections_cut).into_connections();
            #[cfg(all(
                feature = "testing",
                not(any(feature = "shuttle", feature = "turmoil"))
            ))]
            let grpc_incoming = fatal_shutdown_testing::public_connections(grpc_incoming);
            let served = builder
                .add_service(SessionGrpcService::new(grpc_service.clone()))
                .serve_with_incoming_shutdown(grpc_incoming, grpc_shutdown.cancelled_owned())
                .await;
            #[cfg(all(
                feature = "testing",
                not(any(feature = "shuttle", feature = "turmoil"))
            ))]
            fatal_shutdown_testing::block_log_sink_if_asked();
            served.map_err(|e| Report::new(e).change_context(AppError::Serve))
        };
        let http_server = serve_http(
            runtime.clone(),
            service.inner.initialization.clone(),
            service.inner.service_tasks.clone(),
            http_listener,
            listener_shutdown.clone(),
        );
        let https_server = serve_https(
            runtime.clone(),
            service.inner.initialization.clone(),
            service.inner.service_tasks.clone(),
            service.inner.https_certificates.clone(),
            https_listener,
            listener_shutdown.clone(),
        );
        let observability_server = serve_observability_http(
            consensus.observer(),
            service.inner.initialization.clone(),
            runtime.clone(),
            observability_listener,
            listener_shutdown.clone(),
        );
        let web_console_server = serve_web_console_http(
            service.clone(),
            web_console_listener,
            listener_shutdown.clone(),
        );
        let web_console_https_shutdown = listener_shutdown;
        let web_console_https_service = service.clone();
        let web_console_https_server = async move {
            if let (Some(config), Some(listener)) =
                (web_console_tls_server_config, web_console_https_listener)
            {
                serve_web_console_https(
                    web_console_https_service,
                    config,
                    listener,
                    web_console_https_shutdown.clone(),
                )
                .await;
            } else {
                web_console_https_shutdown.cancelled().await;
            }
        };

        let public_listeners_shutdown = shutdown_coordinator.clone();
        let public_listeners = nervix_primitives::task::spawn(async move {
            // Only the gRPC server can fail; the other listeners return once admission closes.
            let (api_result, (), (), (), (), ()) = tokio::join!(
                request_shutdown_on_completion(
                    api_server,
                    public_listeners_shutdown.clone(),
                    PublicListenerKind::Grpc,
                ),
                request_shutdown_on_return(
                    http_server,
                    public_listeners_shutdown.clone(),
                    PublicListenerKind::Http,
                ),
                request_shutdown_on_return(
                    https_server,
                    public_listeners_shutdown.clone(),
                    PublicListenerKind::Https,
                ),
                request_shutdown_on_return(
                    observability_server,
                    public_listeners_shutdown.clone(),
                    PublicListenerKind::Observability,
                ),
                request_shutdown_on_return(
                    web_console_server,
                    public_listeners_shutdown.clone(),
                    PublicListenerKind::Console,
                ),
                request_shutdown_on_return(
                    web_console_https_server,
                    public_listeners_shutdown.clone(),
                    PublicListenerKind::ConsoleTls,
                ),
            );
            api_result
        });

        // Public observation stays available while live policy discovery fences execution.
        // Cancelling this future leaves every task it already started in the same supervised
        // collection that normal node shutdown owns.
        let initialization_result = nervix_primitives::select! {
            biased;
            _ = shutdown_coordinator.requested() => Ok(()),
            result = Box::pin(async {
        #[cfg(feature = "testing")]
        fault_injection.pause_initial_cluster_parameters_if_armed(&node_id).await;
        let observer = consensus.observer();
        let record = membership_reconciliation::wait_for_initial_parameters(
            &cluster, &observer, has_bootstrap_candidates,
        ).await?;
        preflight::validate_selected_policy(
            &record.values,
            &node_id,
            &capabilities,
            &settings.operational,
            &db_path,
        ).change_context(AppError::Preflight)?;
        interconnect.install_cluster_parameters(record.values);
        runtime.install_cluster_parameters(record.values);
        // Runtime admission waits for the same or a later committed publication before installing
        // the graph; a returning node never runs its stale local policy or schedule.
        runtime.set_construction_parameters(record);
        let mut committed = observer.subscribe_cluster_parameters();
        loop {
            nervix_primitives::task::consume_budget().await;
            match service.caught_up_cluster_parameters() {
                Ok(_) => break,
                Err(cluster_parameters::ClusterParameterAdmissionError::AwaitingPublication
                    | cluster_parameters::ClusterParameterAdmissionError::AwaitingCatchUp) => {
                    committed.changed().await.change_context(AppError::ClusterParameterSourceStopped)?;
                }
                Err(error) => {
                    return Err(Report::new(error).change_context(AppError::InvalidClusterParameters));
                }
            }
        }
        #[cfg(feature = "testing")]
        {
            let mut leadership_transfer_rx = runtime.subscribe_leadership_transfers();
            let consensus_for_leadership_transfer = consensus.administrator();
            let leadership_transfer_shutdown = shutdown.clone();
            let leadership_transfer_local_node_id = node_id.clone();
            background_tasks.push(nervix_primitives::task::spawn(async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::select! {
                        _ = leadership_transfer_shutdown.cancelled() => break,
                        request = leadership_transfer_rx.recv() => {
                            match request {
                                Ok(request)
                                    if request.from_node_id == leadership_transfer_local_node_id =>
                                {
                                    if let Err(error) = consensus_for_leadership_transfer
                                        .transfer_leadership_to(request.to_node_id.clone())
                                        .await
                                    {
                                        warn!(
                                            from_node_id = %request.from_node_id,
                                            to_node_id = %request.to_node_id,
                                            error = %error,
                                            "test leadership transfer request failed"
                                        );
                                    }
                                }
                                Ok(_) => {}
                                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                    warn!(
                                        skipped,
                                        "test leadership transfer request receiver lagged"
                                    );
                                }
                                Err(broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
            }));
        }
        let service_for_reconcile = service.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            if reconcile_shutdown.run_until_cancelled(nervix_primitives::expect_lint!(nervix::undeclared_timer, "The scheduling pass delays its first read by a gossip interval. https://app.clickup.com/t/86bd9guau", sleep(startup_delay))).await.is_none() { return; }
            #[cfg(feature = "testing")]
            {
                let observation = fault_injection_for_reconcile
                    .wait_for_initial_voter_heartbeat_if_armed(consensus_for_reconcile.local_node_id());
                if reconcile_shutdown.run_until_cancelled(observation).await.is_none() {
                    return;
                }
            }
            let mut default_user_resolved = false;
            let mut missing_init_default_user_password_warned = false;
            let mut node_rule_observation =
                crate::application::node_rule_observation::NodeRuleObservation::default();
            loop {
                nervix_primitives::task::consume_budget().await;
                // A pass waits on consensus writes and on requests to peers, and neither completes
                // once the peers have stopped. The pass therefore ends with drain support rather
                // than holding terminal teardown until the grace period aborts the whole task.
                let reconcile_pass = async {
                    if consensus_for_reconcile.current_leader().await.as_ref()
                        != Some(consensus_for_reconcile.local_node_id())
                    {
                        return;
                    }
                    let orphaned_alter_committing_domains = consensus_for_reconcile
                        .current_transactions()
                        .await
                        .into_values()
                        .filter(|transaction| {
                            matches!(transaction.state, TransactionState::Committing(_))
                        })
                        .map(|transaction| transaction.domain)
                        .collect::<HashSet<_>>();
                    for (domain, state) in consensus_for_reconcile.current_domains().await {
                        if let DomainStatus::Paused = state.status
                            && !orphaned_alter_committing_domains.contains(&domain)
                            && !runtime_for_reconcile.domain_alter_is_active(&domain)
                        {
                            match consensus_for_reconcile
                                .resume_domain(domain.clone(), None)
                                .await
                            {
                                Ok(()) => {
                                    info!(
                                        domain = domain.as_str(),
                                        "resumed orphaned ALTER pause"
                                    );
                                }
                                Err(error) => {
                                    warn!(
                                        domain = domain.as_str(),
                                        error = %format_args!("{error:#}"),
                                        "failed to resume orphaned ALTER pause"
                                    );
                                }
                            }
                        }
                    }
                    if !default_user_resolved {
                        match UserName::parse(&default_user) {
                            Ok(default_user_id)
                                if consensus_for_reconcile
                                    .current_user(&default_user_id)
                                    .await
                                    .is_none() =>
                            {
                                if let Some(password) = init_default_user_password.clone() {
                                    match prepare_user_record(
                                        runtime_for_reconcile.executor(),
                                        default_user_id.clone(),
                                        password,
                                        nervix_models::EntityLabels::default(),
                                        nervix_models::PasswordCost::try_from(consensus_for_reconcile.cluster_parameters().assured("reconciliation starts after cluster policy initialization").values.password_iterations()).assured("committed policy validates the password cost"),
                                    )
                                    .await
                                    {
                                        Ok(user) => {
                                            let user_name = user.name.clone();
                                            if let Err(error) =
                                                consensus_for_reconcile.create_user(user).await
                                            {
                                                warn!(
                                                    error = %format_args!("{error:#}"),
                                                    "failed to create the configured initial user"
                                                );
                                            } else {
                                                default_user_resolved = true;
                                                info!(
                                                    user = user_name.as_str(),
                                                    "created the configured initial user"
                                                );
                                            }
                                        }
                                        Err(error) => {
                                            warn!(
                                                error = %format_args!("{error:#}"),
                                                "failed to prepare the configured initial user"
                                            );
                                            default_user_resolved = true;
                                        }
                                    }
                                } else if !missing_init_default_user_password_warned {
                                    warn!(
                                        user = default_user.as_str(),
                                        "the initial user is not configured; set \
                                         --initial-user-password or \
                                         NERVIX_INITIAL_USER_PASSWORD before first startup"
                                    );
                                    missing_init_default_user_password_warned = true;
                                }
                            }
                            Ok(_) => {
                                default_user_resolved = true;
                            }
                            Err(error) => {
                                if !missing_init_default_user_password_warned {
                                    warn!(
                                        user = default_user.as_str(),
                                        error = %format_args!("{error:#}"),
                                        "the configured initial user name is invalid"
                                    );
                                    missing_init_default_user_password_warned = true;
                                }
                            }
                        }
                    }
                    service_for_reconcile
                        .observe_node_rule_units(&mut node_rule_observation)
                        .await;
                    loop {
                        nervix_primitives::task::consume_budget().await;
                        let Ok(automatic_schedule_input) =
                            consensus_for_reconcile.automatic_schedule_input().await
                        else {
                            break;
                        };
                        let committing_domains = consensus_for_reconcile
                            .current_transactions()
                            .await
                            .into_values()
                            .filter(|transaction| {
                                matches!(transaction.state, TransactionState::Committing(_))
                            })
                            .map(|transaction| transaction.domain)
                            .collect::<HashSet<_>>();
                        let topology = automatic_schedule_input.topology();
                        let run_evidence = cluster_for_reconcile.run_evidence().await;
                        let member_runs = MemberRuns::of(topology, &run_evidence);
                        #[cfg(feature = "testing")]
                        {
                            fault_injection_for_reconcile
                                .pause_relayed_voter_scheduling_if_armed(
                                    consensus_for_reconcile.local_node_id(),
                                    &cluster_for_reconcile.gossip_state().await.dead_node_ids,
                                )
                                .await;
                            if MemberRuns::every_voter_is_judged(topology, &run_evidence) {
                                fault_injection_for_reconcile.end_restarted_voter_judgement();
                            }
                        }
                        let publication = AutomaticSchedulePublication {
                            committed: &automatic_schedule_input,
                            member_runs: &member_runs,
                        };
                        let live_voters = member_runs.voters().cloned().collect::<Vec<_>>();
                        let schedulable_node_ids =
                            member_runs.candidates().cloned().collect::<Vec<_>>();
                        let scheduling_records = member_runs.current_records(topology);
                        let current_schedule = &automatic_schedule_input.runtime_state().schedule;
                        let live_voter_set = live_voters.iter().cloned().collect::<BTreeSet<_>>();
                        let schedulable_node_set = schedulable_node_ids
                            .iter()
                            .cloned()
                            .collect::<BTreeSet<_>>();
                        // A node that has not installed an admitted revision yet has no graph to
                        // plan from, and schedules nothing until it has.
                        let Some(registry_view) = runtime_admission_for_reconcile.registry_view()
                        else {
                            break;
                        };
                        let active_graphs = registry_view.active_graphs();
                        let active_domains = active_graphs
                            .iter()
                            .map(|(domain, _)| domain.clone())
                            .collect::<HashSet<_>>();
                        let mut automatic_decision_selected = false;
                        let mut automatic_decision_published = false;
                        for (domain, scheduled) in &current_schedule.domains {
                            nervix_primitives::task::consume_budget().await;
                            if active_domains.contains(domain)
                                || committing_domains.contains(domain)
                                || runtime_for_reconcile.domain_alter_is_active(domain)
                            {
                                continue;
                            }
                            let mut failover_schedule = scheduled.clone();
                            let failover_moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
                                &mut failover_schedule,
                                None,
                                &live_voter_set,
                                &crate::application::scheduling::UnitTargets::unconstrained(schedulable_node_set.clone()),
                            );
                            if failover_moves.is_empty() {
                                continue;
                            }
                            for failover_move in &failover_moves {
                                if let Some(replica) = failover_move.promoted_replica.as_ref() {
                                    info!(
                                        domain = domain.as_str(),
                                        node = failover_move.label,
                                        promoted_replica = %replica,
                                        "failover promoted live replica to primary"
                                    );
                                } else if let Some(fallback_node) =
                                    failover_move.fallback_node.as_ref()
                                {
                                    warn!(
                                        domain = domain.as_str(),
                                        node = failover_move.label,
                                        %fallback_node,
                                        "failover found no live replica; moving scheduled node without \
                                         local replicated state"
                                    );
                                }
                            }
                            automatic_decision_selected = true;
                            automatic_decision_published = service_for_reconcile
                                .publish_automatic_schedule(
                                    &publication, Some(scheduled), failover_schedule, "owner failover",
                                )
                                .await;
                            break;
                        }
                        if !automatic_decision_selected {
                            for (domain, graph) in active_graphs {
                                nervix_primitives::task::consume_budget().await;
                                if committing_domains.contains(&domain)
                                    || runtime_for_reconcile.domain_alter_is_active(&domain)
                                {
                                    continue;
                                }
                                let Some(_) =
                                    automatic_schedule_input.runtime_state().domains.get(&domain)
                                else {
                                    continue;
                                };
                                let Some(current) = current_schedule.domain(&domain) else {
                                    continue;
                                };
                                let graph = match graph.with_committed_models(&current.schedule) {
                                    Ok(graph) => graph,
                                    Err(error) => {
                                        warn!(domain = domain.as_str(), error = %format_args!("{error:#}"), "failed to build the graph from committed Models");
                                        continue;
                                    }
                                };
                                #[cfg(feature = "testing")]
                                let schedule = graph.schedule_for_domain_with_mode(
                                    &domain,
                                    &schedulable_node_ids,
                                    usize::try_from(automatic_schedule_input.runtime_state().parameters.verified("scheduling starts after parameter seeding").values.replica_count()).assured("the committed replica count fits a supported target"),
                                    Some(current),
                                    scheduler_mode,
                                 &scheduling_records,);
                                #[cfg(not(feature = "testing"))]
                                let schedule = graph.schedule_for_domain(
                                    &domain,
                                    &schedulable_node_ids,
                                    usize::try_from(automatic_schedule_input.runtime_state().parameters.verified("scheduling starts after parameter seeding").values.replica_count()).assured("the committed replica count fits a supported target"),
                                    Some(current),
                                    &scheduling_records,
                                );
                                let mut schedule = match schedule {
                                    Ok(schedule) => schedule,
                                    Err(error) => { warn!(domain = domain.as_str(), error = %format_args!("{error:#}"), "failed to resolve partition topology"); continue; }
                                };
                                let targets = match crate::application::scheduling::UnitTargets::of_graph(
                                    &graph,
                                    &domain,
                                    &scheduling_records,
                                    schedulable_node_set.clone(),
                                ) {
                                    Ok(targets) => targets,
                                    Err(error) => { warn!(domain = domain.as_str(), error = %format_args!("{error:#}"), "failed to judge the domain's node rules"); continue; }
                                };
                                let mut failover_existing = current.clone();
                                let failover_moves =
                                    SessionServiceImpl::failover_unavailable_scheduled_nodes(
                                        &mut failover_existing,
                                        Some(&schedule),
                                        &live_voter_set,
                                        &targets,
                                    );
                                for failover_move in &failover_moves {
                                    if let Some(replica) = failover_move.promoted_replica.as_ref() {
                                        info!(
                                            domain = domain.as_str(),
                                            node = failover_move.label,
                                            promoted_replica = %replica,
                                            "failover promoted live replica to primary"
                                        );
                                    } else if let Some(fallback_node) =
                                        failover_move.fallback_node.as_ref()
                                    {
                                        warn!(
                                            domain = domain.as_str(),
                                            node = failover_move.label,
                                            %fallback_node,
                                            "failover found no live replica; moving scheduled node \
                                             without local replicated state"
                                        );
                                    }
                                }
                                SessionServiceImpl::merge_existing_schedule_data(
                                    &mut schedule,
                                    Some(&failover_existing),
                                    &live_voters,
                                );
                                if current == &schedule {
                                    continue;
                                }
                                automatic_decision_published = service_for_reconcile
                                    .publish_automatic_schedule(
                                        &publication, Some(current), schedule, "membership or schedulability change",
                                    )
                                    .await;
                                break;
                            }
                        }
                        if !automatic_decision_published {
                            break;
                        }
                    }
                };
                let Some(()) = reconcile_shutdown.run_until_cancelled(reconcile_pass).await else {
                    break;
                };
                #[cfg(feature = "testing")]
                fault_injection_for_reconcile
                    .finish_relayed_voter_scheduling(consensus_for_reconcile.local_node_id());
                nervix_primitives::select! {
                    _ = reconcile_shutdown.cancelled() => break,
                    _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Leader scheduling pass re-reads consensus, run evidence and registry every second. https://app.clickup.com/t/86bd9guau", sleep(scheduling_interval)) => {}
                }
            }
        }));
        background_tasks.push(
            NodeLossJudge {
                proposer: consensus.proposer(),
                cluster: cluster.clone(),
                metrics: runtime.metrics(),
                shutdown: shutdown.clone(),
            }
            .spawn(),
        );
        // This is the node's failure detection: nothing else publishes which peers are live. The
        // runtime's stop relies on it, since a delivery that stop ends may wait for its receiver to
        // be judged gone, so it outlives every other background task and ends once the runtime has
        // stopped.
        failure_detection = Some(
            FailureDetection {
                interconnect: interconnect.clone(),
                cluster: cluster.clone(),
                consensus: consensus.observer(),
                local_node_id: node_id,
                awaiting_initial_bootstrap_peer: has_bootstrap_candidates,
                cadence: health_interval,
                shutdown: shutdown_coordinator.runtime_support_token(),
                fault_injection: fault_injection.clone(),
            }
            .spawn(),
        );
        background_tasks.push(completion::spawn_authoritative_progress_recording(
            application_progress.clone(),
            consensus.observer(),
            shutdown.clone(),
        ));
        background_tasks.push(completion::spawn_application_progress_reporting(
            application_progress.clone(),
            consensus.observer(),
            interconnect.clone(),
            fault_injection.clone(),
            shutdown.clone(),
        ));
        background_tasks.push(nervix_primitives::task::spawn({
            let wire = completion::TransportWire::new(
                interconnect.clone(),
                consensus.observer(),
                application_progress.identity(),
            );
            let shutdown = shutdown.clone();
            async move { completion_exchanges.run(wire, shutdown).await }
        }));

        let parameter_events = events.clone();
        let schedule_rx = consensus.observer().subscribe_schedule();
        let domains_rx = consensus.observer().subscribe_domains();
        let placement_rx = consensus.observer().subscribe_placement_inputs();
        let consensus_for_schedule = consensus.observer();
        let cluster_for_schedule = cluster.clone();
        let schedule_shutdown = shutdown.clone();
        // The service holds this node's runtime, registry, certificates, transport, progress,
        // admission and drain-support token, the handles every application installs with.
        let schedule_service = service.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            runtime_reconciliation::RuntimeReconciliation::new(
                schedule_rx,
                domains_rx,
                placement_rx,
                schedule_shutdown,
                schedule_service.inner.runtime_admission.retry_interval(),
            )
            .run(Some((&consensus_for_schedule, &cluster_for_schedule)), None, |mut announced_parameters| {
                let events = &parameter_events;
                let cluster = &cluster_for_schedule;
                let consensus = &consensus_for_schedule;
                let service = &schedule_service;
                async move {
                    #[cfg(feature = "testing")]
                    service.hold_background_reconciliation_if_armed().await;
                    let outcome = service
                        .apply_current_cluster_state_within(ApplicationBound::ClusterBudget)
                        .await;
                    if outcome.is_ok() {
                        cluster_parameters::announce_parameter_installation(
                            events,
                            cluster,
                            consensus,
                            &mut announced_parameters,
                        )
                        .await;
                    }
                    (announced_parameters, outcome)
                }
            })
            .await;
        }));
        #[cfg(feature = "testing")]
        service.register_wasm_state_reset_test_coordinator(&fault_injection, shutdown.clone());
        #[cfg(feature = "testing")]
        service.register_application_progress_test_queries(&fault_injection, shutdown.clone());
        let domain_clock_progress_service = service.clone();
        interconnect
            .register_handler::<RemoteDomainClockProgressRequest, _, _>(move |context, request| {
                let service = domain_clock_progress_service.clone();
                async move {
                    service.handle_domain_clock_progress(context.peer_node_id(), request);
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let clock_attach_service = service.clone();
        interconnect
            .register_handler::<nervix_interconnect::DomainClockAttachRequest, _, _>(move |context, request| {
                let service = clock_attach_service.clone();
                async move {
                    service.inner.domain_clock_attachments.attach(
                        context.peer_node_id(),
                        context.peer_process_epoch(),
                        &request,
                    )
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let resource_archive_service = service.clone();
        interconnect
            .register_stream_handler::<FetchResourceArchive, _, _>(move |_context, request| {
                let service = resource_archive_service.clone();
                async move {
                    let reader = service
                        .inner
                        .resource_store
                        .open_archive(&request.id)
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    let archive_bytes = reader.archive_bytes();
                    let chunks = stream::unfold(Some(reader), |reader| async move {
                        let mut reader = reader?;
                        match reader.next_chunk().await {
                            Ok(Some(chunk)) => Some((Ok(chunk), Some(reader))),
                            Ok(None) => None,
                            Err(error) => Some((Err(StreamHandlerError::with_cause(error)), None)),
                        }
                    });
                    Ok(StreamingResponse::new(archive_bytes, chunks))
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let resource_replica_service = service.clone();
        service
            .register_backup_state_handlers(&interconnect)
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        interconnect
            .register_handler::<PublishResourceReplica, _, _>(move |context, request| {
                let service = resource_replica_service.clone();
                async move {
                    if request.replica.key.node.node_id() != context.peer_node_id() {
                        return Err(ResourceInterconnectError::ReplicaOrigin {
                            authenticated: context.peer_node_id().clone(),
                            declared: request.replica.key.node.node_id().clone(),
                        });
                    }
                    service
                        .inner
                        .consensus
                        .put_resource_replica(request.replica)
                        .await
                        .map_err(ResourceInterconnectError::replica_publish)
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        service
            .inner
            .client_producers
            .serve_links(&interconnect)
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        service
            .inner
            .client_consumers
            .serve_links(&interconnect)
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        service
            .inner
            .client_endpoint_availability
            .serve(&interconnect)
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let describe_ingestor_service = service.clone();
        interconnect
            .register_handler::<RemoteDescribeIngestorRequest, _, _>(move |_context, request| {
                let service = describe_ingestor_service.clone();
                async move { service.handle_describe_ingestor_request(request).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let describe_snapshot_service = service.clone();
        let describe_inferencer_service = service.clone();
        interconnect
            .register_handler::<nervix_interconnect::DescribeInferencerRequest, _, _>(move |_context, request| {
                let service = describe_inferencer_service.clone();
                async move { service.handle_describe_inferencer_request(request).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        interconnect
            .register_handler::<DescribeStateSnapshot, _, _>(move |_context, request| {
                let service = describe_snapshot_service.clone();
                async move {
                    let subject = RemoteOperationSubject::state(&request.placement);
                    match crate::runtime::RuntimeStatePlacement::from_remote(request.placement) {
                        Ok(placement) => {
                            service
                                .inner
                                .runtime
                                .describe_sealed_materialized_snapshot(
                                    &placement,
                                    request.after_revision,
                                )
                                .await
                        }
                        Err(error) => {
                            Err(RemoteOperationFailure::failed(subject, error.to_string()))
                        }
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let fetch_snapshot_service = service.clone();
        interconnect
            .register_stream_handler::<FetchStateSnapshot, _, _>(move |_context, request| {
                let service = fetch_snapshot_service.clone();
                async move {
                    service
                        .inner
                        .runtime
                        .stream_sealed_materialized_snapshot(request)
                        .await
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let holdings_awaited_service = service.clone();
        interconnect
            .register_handler::<nervix_interconnect::PartitionHoldingsAwaitedRequest, _, _>(
                move |_context, request| {
                    let service = holdings_awaited_service.clone();
                    async move {
                        service
                            .inner
                            .runtime
                            .partition_holdings_changed(request)
                            .await
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let units_awaited_service = service.clone();
        interconnect
            .register_handler::<nervix_interconnect::MaterializedUnitsAwaitedRequest, _, _>(
                move |_context, request| {
                    let service = units_awaited_service.clone();
                    async move {
                        service
                            .inner
                            .runtime
                            .materialized_units_changed(request)
                            .await
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        service.register_materialized_inspection_interconnect_handlers()?;
        service.register_processor_inspection_interconnect_handler()?;
        service.register_state_replication_interconnect_handlers()?;

        let describe_relay_service = service.clone();
        interconnect
            .register_handler::<RemoteDescribeRelayRequest, _, _>(move |_context, request| {
                let service = describe_relay_service.clone();
                async move {
                    RemoteDescribeRelayResponse {
                        result: service.handle_describe_stream_request(request).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let dataflow_status_service = service.clone();
        interconnect
            .register_handler::<RemoteDataflowNodeStatusRequest, _, _>(move |_context, request| {
                let service = dataflow_status_service.clone();
                async move {
                    RemoteDataflowNodeStatusResponse {
                        result: service.handle_dataflow_node_status_request(request).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let entity_gate_service = service.clone();
        interconnect
            .register_handler::<RemoteEntityGateRequest, _, _>(move |_context, request| {
                let service = entity_gate_service.clone();
                async move {
                    let subject = RemoteOperationSubject::domain(&request.domain);
                    let deadline = nervix_primitives::time::Instant::now()
                        .checked_add(Duration::from_millis(request.deadline_millis));
                    let result = match deadline {
                        Some(deadline) => {
                            service
                                .engage_requested_entity_gate(
                                    &request,
                                    EntityGateLease {
                                        deadline,
                                        reason: &request.reason,
                                    },
                                )
                                .await
                        }
                        None => Err(RemoteOperationFailure::failed(
                            subject,
                            "entity gate deadline exceeds the monotonic clock",
                        )),
                    };
                    #[cfg(feature = "testing")]
                    if result.is_ok() {
                        service
                            .pause_entity_gate_response_if_armed(&request.domain)
                            .await;
                    }
                    RemoteEntityGateResponse { result }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        service.register_wasm_state_reset_service(shutdown.clone())?;
        service.register_mqtt_session_retirement_service(shutdown.clone())?;
        service.register_wasm_state_recovery_interconnect_handler()?;
        service.register_partition_transition_handler()?;
        service.register_branch_ownership_handler()?;
        service.register_stopping_node_drain_handler()?;
        service.register_wasm_state_recovery_coordinator(shutdown.clone());
        service.register_partition_transition_retirement(shutdown.clone());

        service
            .register_drain_handler()
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let entity_gate_release_service = service.clone();
        interconnect
            .register_handler::<RemoteEntityGateReleaseRequest, _, _>(move |_context, request| {
                let service = entity_gate_release_service.clone();
                async move {
                    RemoteEntityGateReleaseResponse {
                        result: service
                            .release_local_entity_gate(
                                &request.coordination,
                                &request.domain,
                                request.settled_at,
                            )
                            .await
                            .map_err(|error| {
                                error.current_context().as_remote_failure(
                                    RemoteOperationSubject::domain(&request.domain),
                                )
                            }),
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        service.register_wasm_state_inspection_interconnect_handlers()?;

        let describe_metrics_service = service.clone();
        interconnect
            .register_handler::<RemoteDescribeMetricsRequest, _, _>(move |_context, request| {
                let service = describe_metrics_service.clone();
                async move {
                    RemoteDescribeMetricsResponse {
                        result: service.handle_describe_metrics_request(request).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let held_memory_service = service.clone();
        interconnect
            .register_handler::<RemoteDescribeHeldMemoryRequest, _, _>(move |_context, _request| {
                let answer = held_memory::describe_local_held_memory(&held_memory_service.inner.runtime);
                async move { answer }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let describe_lookup_service = service.clone();
        interconnect
            .register_handler::<RemoteDescribeLookupRequest, _, _>(move |_context, request| {
                let service = describe_lookup_service.clone();
                async move {
                    RemoteDescribeLookupResponse {
                        result: service.handle_describe_lookup_request(request).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let lookup_service = service.clone();
        interconnect
            .register_handler::<RemoteLookupRequest, _, _>(move |_context, request| {
                let service = lookup_service.clone();
                async move {
                    let subject = RemoteOperationSubject::entity(
                        &request.domain,
                        ModelKind::Lookup,
                        request.name.clone(),
                    );
                    let result = match service.handle_lookup_request(request).await {
                        Ok(Some(record)) => {
                            let mapping_input = record
                                .encode_arrow_ipc(service.inner.runtime.executor())
                                .await
                                .map(|body| Some(body.to_vec()));
                            match mapping_input {
                                Ok(mapped_value) => Ok(mapped_value),
                                Err(error) => {
                                    Err(RemoteOperationFailure::failed(subject, error.to_string()))
                                }
                            }
                        }
                        Ok(None) => Ok(None),
                        Err(failure) => Err(failure),
                    };
                    RemoteLookupResponse { result }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let subscription_interest_service = service.clone();
        interconnect
            .register_handler::<RemoteSubscriptionInterestVisibilityRequest, _, _>(
                move |context, request| {
                    let service = subscription_interest_service.clone();
                    async move {
                        #[cfg(feature = "testing")]
                        if service
                            .inner
                            .runtime
                            .fault_injection()
                            .take_interest_visibility_refusal(
                                service.inner.consensus.local_node_id(),
                            )
                        {
                            return RemoteSubscriptionInterestVisibilityResponse {
                                result: Err(RemoteOperationFailure::rejected(
                                    RemoteOperationSubject::subscription_interest(
                                        &request.domain,
                                        &request.relay,
                                        &request.subscriber,
                                    ),
                                )),
                            };
                        }
                        let result = if request.subscriber.node_id() != context.peer_node_id() {
                            Err(RemoteOperationFailure::rejected(
                                RemoteOperationSubject::subscription_interest(
                                    &request.domain,
                                    &request.relay,
                                    &request.subscriber,
                                ),
                            ))
                        } else {
                            service
                                .inner
                                .cluster
                                .wait_for_subscription_interest(
                                    &request.subscriber,
                                    request.domain.as_str(),
                                    request.relay.as_str(),
                                    request.minimum_version,
                                )
                                .await;
                            Ok(())
                        };
                        RemoteSubscriptionInterestVisibilityResponse { result }
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let capture_handoff_service = service.clone();
        interconnect
            .register_handler::<RemoteCaptureOwnershipHandoffStateRequest, _, _>(
                move |_context, request| {
                    let service = capture_handoff_service.clone();
                    async move {
                        let result: OwnershipHandoffResult<_> = async {
                            if request.source != *service.inner.consensus.local_node_id() {
                                return Err(OwnershipHandoffError::participant(format!(
                                    "ownership handoff capture targets source node '{}' but \
                                     reached '{}'",
                                    request.source,
                                    service.inner.consensus.local_node_id()
                                )));
                            }
                            SessionServiceImpl::verify_ownership_handoff_node_incarnation(
                                &service.available_node_incarnations().await,
                                &request.source,
                                request.source_incarnation,
                                "source",
                            )?;
                            let scheduled = service
                                .prepare_owner_control_request(
                                    &request.domain,
                                    request.entity.kind,
                                    request.entity.identifier.clone(),
                                )
                                .await
                                .map_err(|failure| {
                                    OwnershipHandoffError::participant(failure.to_string())
                                })?;
                            if !scheduled.placement.unit(request.unit).is_some_and(|unit| {
                                unit.is_primary_on(service.inner.consensus.local_node_id())
                            }) {
                                return Err(OwnershipHandoffError::participant(format!(
                                    "{} '{}' is not owned by this source node",
                                    request.entity.kind.as_str(),
                                    request.entity.identifier.as_str()
                                )));
                            }
                            service
                                .inner
                                .runtime
                                .capture_selected_ownership_handoff_state(
                                    &request.coordination,
                                    &request.domain,
                                    &request.entity,
                                    request.unit,
                                    request.base_schedule_fingerprint,
                                    request.selection,
                                )
                                .await
                        }
                        .await;
                        match result {
                            Ok(checkpoints) => Ok(checkpoints),
                            Err(error) => Err(OwnershipHandoffError::remote_rejection(&error)),
                        }
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        service
            .register_prepare_ownership_handoff_handler(&interconnect)
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let forced_recovery_service = service.clone();
        interconnect
            .register_handler::<RemotePrepareForcedOwnershipRecoveryRequest, _, _>(
                move |_context, request| {
                    let service = forced_recovery_service.clone();
                    async move {
                        let result = service.prepare_local_forced_ownership_recovery(request).await;
                        match result {
                            Ok(preparation) => Ok(preparation),
                            Err(error) => Err(OwnershipHandoffError::remote_rejection(&error)),
                        }
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let discard_forced_recovery_service = service.clone();
        interconnect
            .register_handler::<DiscardForcedOwnershipRecoveryRequest, _, _>(move |_context, request| {
                let service = discard_forced_recovery_service.clone();
                async move {
                    service.discard_local_forced_ownership_recovery(request.preparation).await
                        .map_err(|error| OwnershipHandoffError::remote_rejection(&error))
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let confirm_handoff_service = service.clone();
        interconnect
            .register_handler::<RemoteConfirmOwnershipHandoffStateRequest, _, _>(
                move |_context, request| {
                    let service = confirm_handoff_service.clone();
                    async move {
                        match service.confirm_local_ownership_handoff_state(request).await {
                            Ok(()) => Ok(()),
                            Err(error) => Err(OwnershipHandoffError::remote_rejection(&error)),
                        }
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let activate_handoff_service = service.clone();
        interconnect
            .register_handler::<RemoteActivateOwnershipHandoffStateRequest, _, _>(
                move |_context, request| {
                    let service = activate_handoff_service.clone();
                    async move {
                        let result = service
                            .activate_local_ownership_handoff_state(&request)
                            .await;
                        match result {
                            Ok(()) => Ok(()),
                            Err(error) => Err(OwnershipHandoffError::remote_rejection(&error)),
                        }
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let discard_handoff_service = service.clone();
        interconnect
            .register_handler::<RemoteDiscardOwnershipHandoffStateRequest, _, _>(
                move |_context, request| {
                    let service = discard_handoff_service.clone();
                    async move {
                        let result = service
                            .inner
                            .runtime
                            .discard_prepared_ownership_handoff_state(
                                &request.coordination,
                                &request.operation_id,
                                &request.domain,
                                &request.entity,
                                request.unit,
                            );
                        match result {
                            Ok(()) => Ok(()),
                            Err(error) => Err(OwnershipHandoffFailure::rejected(error.to_string())),
                        }
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        service
            .register_ownership_handoff_reconciliation_handler(&interconnect)
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let ownership_handoff_reconciliation_service = service.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            ownership_handoff_reconciliation_service
                .run_ownership_handoff_preparation_reconciliation()
                .await;
        }));

        let leader_maintenance_service = service.clone();
        let leader_maintenance_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            maintenance::run_leader_maintenance(
                leader_maintenance_service,
                leader_maintenance_shutdown,
            )
            .await;
        }));

        // A backup archive outlives leadership on the node that assembled it, so every node
        // releases the archives and stages nothing can take any more.
        let archive_retention_service = service.clone();
        let archive_retention_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            maintenance::run_archive_retention(
                archive_retention_service,
                archive_retention_shutdown,
            )
            .await;
        }));

        let restore_maintenance_service = service.clone();
        let restore_maintenance_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            maintenance::run_restore_staging_maintenance(
                restore_maintenance_service,
                restore_maintenance_shutdown,
                restore_staging_memory_retry,
            )
            .await;
        }));

        let clock_authority_service = service.clone();
        let clock_authority_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            run_domain_clock_authority_reconciliation(
                clock_authority_service,
                clock_authority_shutdown,
            )
            .await;
        }));

        let runtime_event_service = service.clone();
        let runtime_event_shutdown = shutdown.clone();
        let mut runtime_event_rx = runtime.subscribe_events();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    _ = runtime_event_shutdown.cancelled() => break,
                    received = runtime_event_rx.recv() => match received {
                        Ok(RuntimeEvent::Error(event)) => {
                            let mut node_ids =
                                runtime_event_service.inner.cluster.live_node_ids().await;
                            node_ids.sort();
                            node_ids.dedup();
                            for node_id in node_ids {
                                nervix_primitives::task::consume_budget().await;
                                if node_id == runtime_event_service.inner.consensus.local_node_id().clone() {
                                    continue;
                                }
                                if let Err(error) = runtime_event_service
                                    .dispatch_interconnect_control(
                                        &node_id,
                                        ControlEnvelope::RuntimeErrorEvent(
                                            RemoteRuntimeErrorEvent {
                                                message: event.message.clone(),
                                                error: event.error.clone(),
                                            },
                                        ),
                                    )
                                    .await
                                {
                                    warn!(
                                        %node_id,
                                        error = %format_args!("{error:#}"),
                                        "failed to fan out runtime error event"
                                    );
                                }
                            }
                        }
                        // The peers never learn about the errors this node skipped, so the count
                        // is logged here to keep the gap attributable to load rather than silence.
                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                            warn!(skipped, "runtime error fan-out fell behind the event bus");
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }));

        let resource_service = service.clone();
        let resource_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            let mut resources_changed = resource::ResourceChanges::new(
                resource_service.inner.consensus.subscribe_resources(),
            );
            let mut cluster_changed = resource_service.inner.cluster.subscribe_state_changes().await;
            let mut topology_changed = resource_service.inner.consensus.subscribe_topology();
            let mut upload_execution_released = resource_service
                .inner
                .resource_upload_executions
                .subscribe_releases();
            #[cfg(feature = "testing")]
            let mut source_discovery_changed = resource_service
                .inner
                .runtime
                .fault_injection()
                .subscribe_resource_source_discovery_changes();
            let mut reconciliation = resource::ResourceReconciliation::default();
            loop {
                nervix_primitives::task::consume_budget().await;
                if resource_shutdown.is_cancelled() {
                    break;
                }
                #[cfg(feature = "testing")]
                resource_service.inner.runtime.fault_injection().record_resource_reconciliation_pass(
                    resource_service.inner.consensus.local_node_id(),
                );
                resource_service.reconcile_resources_once(&mut reconciliation).await;
                let retry_at = reconciliation.next_retry();
                let waiting_on_upload_execution = reconciliation.waiting_on_upload_execution();
                let retry = async move {
                    if let Some(deadline) = retry_at {
                        nervix_primitives::declare_timer!(
                            retry,
                            "Retry a failed resource fetch or local installation at control-plane-resource-replication-retry-interval because no event announces recovery",
                            setting = "control-plane-resource-replication-retry-interval" => nervix_primitives::time::sleep_until(deadline)
                        ).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                let upload_release = async {
                    if waiting_on_upload_execution {
                        upload_execution_released.changed().await.assured(
                            "the resource service retains its upload execution owner",
                        );
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                #[cfg(feature = "testing")]
                let source_change = async {
                    source_discovery_changed.changed().await.assured(
                        "the testing fault owner retains its source-discovery sender while the application runs",
                    );
                };
                #[cfg(not(feature = "testing"))]
                let source_change = std::future::pending::<()>();
                nervix_primitives::select! {
                    _ = resource_shutdown.cancelled() => break,
                    open = resources_changed.changed() => {
                        if !open { break; }
                    }
                    _ = cluster_changed.wait_for_change_or_next_unavailability() => {
                        reconciliation.publication_conditions_changed();
                    }
                    _ = source_change => {}
                    _ = upload_release => {}
                    open = topology_changed.changed() => {
                        if !open { break; }
                        reconciliation.publication_conditions_changed();
                    }
                    _ = retry => {}
                }
            }
        }));

        let clock_service = service.clone();
        let clock_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            let mut domain_state_rx = clock_service.inner.runtime.subscribe_domain_state();
            // The clock owner installs committed authority fences ahead of graph installation and
            // attaches after each runtime revision its domain clocks match, so it follows committed
            // domain and schedule changes itself.
            let mut committed_domains_rx = clock_service.inner.consensus.subscribe_domains();
            let mut committed_schedule_rx = clock_service.inner.consensus.subscribe_schedule();
            let mut tasks: HashMap<DomainName, DomainClockTask> = HashMap::new();
            let mut retirements = DomainClockRetirements::default();
            let mut attachment_senders = DomainClockAttachmentSenders::default();

            loop {
                nervix_primitives::task::consume_budget().await;
                let state = clock_service.inner.consensus.current_runtime_state().await;
                clock_service.install_committed_domain_clocks(&state);
                reconcile_domain_clock_tasks(
                    &clock_service,
                    &clock_shutdown,
                    &state,
                    &mut tasks,
                    &mut retirements,
                    &mut clock_attachment_installation,
                )
                .await;
                attachment_senders.reconcile(&clock_service, &clock_shutdown, &state).await;
                nervix_primitives::select! {
                    _ = clock_shutdown.cancelled() => break,
                    changed = domain_state_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                    changed = committed_domains_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                    changed = committed_schedule_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                    _ = retirements.join_next(), if !retirements.is_empty() => {}
                }
            }

            clock_attachment_installation.clear();
            attachment_senders.stop_all().await;
            for (_, task) in tasks {
                task.task.stop().await;
            }
            retirements.stop_all().await;
        }));

        let partition_topology_service = service.clone();
        let partition_topology_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            run_partition_topology_watchers(partition_topology_service, partition_topology_shutdown).await;
        }));

        let (interconnect_relay_payload_lane, interconnect_relay_payload_rx) =
            InterconnectRelayPayloadLane::new();
        let relay_payload_shutdown = shutdown.clone();
        let runtime_for_relay_payloads = runtime.clone();
        let relay_payload_node = service.inner.interconnect.node_id().clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            InterconnectRelayPayloadLane::run(
                interconnect_relay_payload_rx,
                runtime_for_relay_payloads,
                relay_payload_node,
                relay_payload_shutdown,
            )
            .await;
        }));

        let interconnect_shutdown = shutdown.clone();
        let runtime_for_interconnect = runtime.clone();
        let service_for_interconnect = service.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    _ = interconnect_shutdown.cancelled() => break,
                    message = interconnect_rx.recv() => {
                        let Some(message) = message else {
                            break;
                        };
                        debug!(
                            peer_addr = %message.peer_addr,
                            peer_node_id = %message.peer_node_id,
                            "received interconnect envelope"
                        );
                        let Some(envelope) = interconnect_relay_payload_lane
                            .route(
                                &message.peer_node_id,
                                message.envelope,
                                message.relay_admission,
                            )
                        else {
                            continue;
                        };
                        match envelope {
                            Envelope::RelayPayload(_) => {
                                unreachable!("relay payloads are routed to their dedicated lane")
                            }
                            Envelope::Ack(ack) => {
                                runtime_for_interconnect.handle_remote_ack_resolution(ack);
                            }
                            Envelope::Control(ControlEnvelope::Terminate) => {}
                            Envelope::Control(
                                ControlEnvelope::Request(_) | ControlEnvelope::Response(_),
                            ) => {
                                unreachable!("typed requests are consumed by the interconnect")
                            }
                            Envelope::Control(ControlEnvelope::StateReplicationAck(ack)) => {
                                let placement = match crate::runtime::RuntimeStatePlacement::from_remote(
                                    ack.placement,
                                ) {
                                    Ok(placement) => placement,
                                    Err(error) => {
                                        warn!(error = %format_args!("{error:#}"), "failed to decode state replication ack placement");
                                        continue;
                                    }
                                };
                                service_for_interconnect.inner.runtime.handle_state_replication_ack(
                                    &message.peer_node_id,
                                    crate::runtime::StateSyncAck {
                                        placement,
                                        revision: nervix_models::CheckpointRevision::new(ack.lineage, ack.lsm),
                                    },
                                );
                            }
                            Envelope::Control(ControlEnvelope::StateCheckpointAvailable(
                                checkpoint,
                            )) => {
                                service_for_interconnect
                                    .inner
                                    .runtime
                                    .handle_state_checkpoint_available(
                                        &message.peer_node_id,
                                        checkpoint,
                                    );
                            }
                            Envelope::Control(ControlEnvelope::BranchCheckpointsChanged(
                                changed,
                            )) => {
                                service_for_interconnect
                                    .inner
                                    .runtime
                                    .handle_branch_checkpoints_changed(
                                        &message.peer_node_id,
                                        changed,
                                    );
                            }
                            Envelope::Control(ControlEnvelope::StateReplicaReadiness(said)) => {
                                service_for_interconnect
                                    .inner
                                    .runtime
                                    .handle_state_replica_readiness(&message.peer_node_id, said);
                            }
                            Envelope::Control(ControlEnvelope::RuntimeErrorEvent(event)) => {
                                service_for_interconnect
                                    .inner
                                    .events
                                    .report_runtime_error(event.message, event.error);
                            }
                        }
                    }
                }
            }
        }));
        let cluster_events = events.clone();
        let mut cluster_event_rx = cluster.subscribe_events();
        let cluster_events_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    _ = cluster_events_shutdown.cancelled() => break,
                    received = cluster_event_rx.recv() => match received {
                        Ok(change) => {
                            cluster_events.relay_info(NoticeKind::Membership, change.to_string());
                        }
                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                            warn!(skipped, "cluster event relay fell behind the event bus");
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }));
        let consensus_events = events.clone();
        let mut consensus_event_rx = consensus.observer().subscribe_events();
        let consensus_events_shutdown = shutdown.clone();
        background_tasks.push(nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    _ = consensus_events_shutdown.cancelled() => break,
                    received = consensus_event_rx.recv() => match received {
                        Ok(message) => {
                            consensus_events.relay_info(NoticeKind::Leadership, message);
                        }
                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                            warn!(skipped, "consensus event relay fell behind the event bus");
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }));

                service.inner.initialization.complete();
                background_tasks.push(nervix_primitives::task::spawn(licensing::run(service.clone(), shutdown.clone())));
                background_tasks.push(nervix_primitives::task::spawn(licensing::run_notices(service.clone(), shutdown.clone())));
                background_tasks.push(nervix_primitives::task::spawn(licensing::stop_gate::run(service.clone(), shutdown.clone())));
                background_tasks.push(nervix_primitives::task::spawn(domain_stop::run(service.clone(), shutdown.clone())));
                Ok::<(), Report<AppError>>(())
            }) => result,
        };
        if let Err(error) = &initialization_result {
            error!(error = %format_args!("{error:#}"), "node initialization was refused");
            match shutdown_coordinator.request_stop() {
                ShutdownRequestOutcome::Accepted(_) => {
                    debug!("node initialization refusal requested shutdown");
                }
                ShutdownRequestOutcome::AlreadyRequested(_) => {
                    debug!("the node was already stopping when initialization was refused");
                }
            }
        }

        // The node serves until its first stop request, whether a termination signal, the caller
        // embedding the application, or a failed listener made it.
        shutdown_coordinator.requested().await;

        let terminating = cluster.mark_local_terminating().await;
        shutdown_coordinator.stop_admission();
        let listeners = join_public_listeners(public_listeners, &shutdown_coordinator).await;
        // A node that is turning off takes part in nothing but saving and moving its own work:
        // the commits, commands and coordination its services still run end here, and recovery
        // completes what they left undone.
        service.inner.service_tasks.stop();
        // Each of them ends at its next await. Waiting for that before the save means none of them
        // sees a later step of the stop, such as the end of drain support at terminal teardown, so
        // none records an outcome of its own about the node stopping: the leader that follows, or
        // this node after its restart, continues each command as it continues any in progress.
        service.inner.service_tasks.wait_stopped().await;
        shutdown_coordinator.begin_save(listeners.outcome);

        // The save has no limit of its own: it waits only for work in motion, which ends on its
        // own. The shutdown timeout bounds only the moves that follow it.
        let saving = graceful_shutdown_drain && runtime_admission.is_admitted();
        let save = if saving {
            #[cfg(all(
                feature = "testing",
                not(any(feature = "shuttle", feature = "turmoil"))
            ))]
            fatal_shutdown_testing::hold_phase("save").await;
            Some(service.save_local_node_before_moves().await)
        } else {
            None
        };
        let deadline = shutdown_coordinator.begin_moves(ShutdownPhaseOutcome::Completed);
        let moves = match save {
            Some(save) => service.move_local_node_for_shutdown(save, deadline).await,
            None => ShutdownMoveOutcome::NowhereToMove,
        };
        shutdown_coordinator.begin_terminal_teardown(moves);
        #[cfg(all(
            feature = "testing",
            not(any(feature = "shuttle", feature = "turmoil"))
        ))]
        fatal_shutdown_testing::hold_phase("teardown").await;
        // A teardown still running past the shutdown timeout names the step it stays on. The task
        // ends with the teardown.
        let teardown_report = nervix_primitives::task::spawn(
            TerminalTeardownReport::new(shutdown_coordinator.clone(), runtime.stop_steps())
                .run()
                .in_current_span(),
        );

        let grace_period = shutdown_coordinator.task_grace_period();
        // Failure detection is not among them: it stops only once the runtime has, below.
        let background_task_shutdowns = background_tasks.into_iter().map(|task| {
            await_background_task_shutdown(task, "application background task", grace_period)
        });
        let background_task_outcomes = join_all(background_task_shutdowns).await;
        let mut terminal_teardown_outcome = ShutdownPhaseOutcome::Completed;
        for task_outcome in background_task_outcomes {
            terminal_teardown_outcome = terminal_teardown_outcome.combine(task_outcome);
        }
        // A service task spawned since the node turned off ends before it starts; this reaps any
        // still tracked, so none outlives the runtime.
        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::ServiceTasks);
        service.inner.service_tasks.wait_stopped().await;
        service.inner.drain_peers.finish().await;
        // An installation of the committed state that a background or service task, or a request
        // handler, began still runs in a task of the runtime admission, which holds the
        // installation turn until the installation ends. Taking the turn waits for the last one,
        // and keeping it means none begins afterwards, so the runtime never stops in the middle of
        // an installation.
        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::Installations);
        runtime_admission.finish_installations().await;
        // The services below own this node's remaining tasks, connections, and storage, and
        // stopping them is what releases those, so each stop runs to completion rather than being
        // abandoned. A stop that hangs is ended by the platform supervising the node.
        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::Runtime);
        // An execution no save stopped is what this node's termination itself ends: each of its
        // tasks finishes the work in its hands, within the termination's own limit, the shutdown
        // timeout, which ends a task still running then.
        match deadline.passes_at() {
            Some(limit) => runtime.shutdown_within(limit).await,
            None => runtime.shutdown().await,
        }
        // Failure detection judged the node's peers while the runtime stopped, since a delivery the
        // runtime ended may have waited for it to judge a peer gone. Nothing waits for it any more.
        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::FailureDetection);
        if let Some(failure_detection) = failure_detection {
            let outcome = await_background_task_shutdown(
                failure_detection,
                "failure detection",
                grace_period,
            )
            .await;
            terminal_teardown_outcome = terminal_teardown_outcome.combine(outcome);
        }
        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::Consensus);
        ApplicationStartup::stop_consensus(&consensus, &fault_injection).await;
        // Gossip is the last thing the node gives up: its peers must hear that it is terminating
        // before it goes silent.
        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::Membership);
        cluster
            .let_terminating_advertisement_propagate(
                terminating,
                settings.membership.terminating_propagation(),
            )
            .await;
        let cluster_shutdown_result = cluster
            .shutdown()
            .await
            .change_context(AppError::ShutdownCluster);
        let gossip_outcome =
            await_background_task_shutdown(gossip_watch, "gossip supervision", grace_period).await;
        terminal_teardown_outcome = terminal_teardown_outcome.combine(gossip_outcome);
        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::Interconnect);
        interconnect
            .shutdown(Some(startup::teardown_ceiling(grace_period)))
            .await;

        shutdown_coordinator.enter_teardown_step(TerminalTeardownStep::Storage);
        let executor = runtime.executor().clone();
        #[cfg(feature = "testing")]
        let stopping_fault_injection = fault_injection.clone();
        #[cfg(feature = "testing")]
        let stopping_node = consensus.proposer().local_node_id().clone();
        let database_owner_outcome = ApplicationStartup::close_stores(&executor, move || {
            drop(service);
            drop(runtime);
            drop(consensus);
            drop(cluster);
            drop(interconnect);
            #[cfg(feature = "testing")]
            stopping_fault_injection.flush_node_database_if_armed(&stopping_node, &db);
            ApplicationStartup::close_node_database(db, &local_databases.node);
        })
        .await;
        if let Err(error) = &database_owner_outcome {
            error!(error = ?error, "failed to close the node's stores");
        }

        if cluster_shutdown_result.is_err() || database_owner_outcome.is_err() {
            terminal_teardown_outcome =
                terminal_teardown_outcome.combine(ShutdownPhaseOutcome::Abandoned);
        }
        shutdown_coordinator.finish(terminal_teardown_outcome);
        // The teardown has ended, so the report of it has too.
        teardown_report
            .join_after_shutdown("terminal teardown report")
            .await;

        let refused_join = join_refusal.borrow().clone();
        if let Some(refusal) = refused_join {
            return Err(Report::new(refusal).change_context(AppError::JoinRefused));
        }
        if let Some(fatal) = shutdown_coordinator.fatal_report() {
            return Err(Report::new(fatal.primary).change_context(AppError::FatalShutdown));
        }
        if let Ok(failure) = membership_failure.try_recv() {
            return Err(failure);
        }
        initialization_result?;
        listeners.result?;
        cluster_shutdown_result?;
        database_owner_outcome?;
        let outcome = shutdown_coordinator
            .outcome()
            .verified("the terminal-teardown phase finished above");
        if outcome.disrupted() {
            return Err(Report::new(AppError::ShutdownDisrupted));
        }

        Ok(())
    }
}

/// What the edges expose. Everything else this module and its submodules declare is
/// `pub(in crate::application)` or narrower, so the binary and the test harness reach the server
/// only through the names below.
pub use error::AppError;
#[cfg(not(feature = "turmoil"))]
pub use process_signals::ProcessSignals;
pub use tracing_setup::{
    NodeTraceExport, TraceCollector, TracingGuard, init_tracing, init_tracing_to_file,
};
pub use transaction::{InspectedReportError, InspectingSession, TransactionInspectionOutcome};

#[cfg(test)]
#[path = "application/tests.rs"]
mod tests;
