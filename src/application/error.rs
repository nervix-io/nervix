//! What can go wrong before this node is serving.
//!
//! Layer: edges.
//!
//! - **Owns.** The error the binary returns when startup cannot complete.
//! - **Depends on.** Nothing but the messages its variants carry.
//! - **Must not know.** Any failure a running node recovers from on its own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("invalid listener bounds")]
    InvalidListenerSettings,
    #[error("invalid cluster parameters")]
    InvalidClusterParameters,
    #[error("the source of the cluster parameters stopped during startup")]
    ClusterParameterSourceStopped,
    #[error("failed to create the first cluster signing identity")]
    SeedClusterIdentity,
    #[error("failed to seed the cluster parameters")]
    SeedClusterParameters,
    #[error("failed to reconcile cluster membership")]
    ReconcileMembership,
    #[error("consensus stopped while coordinating cluster membership")]
    MembershipConsensusStopped,
    #[error("invalid --initial-user-password")]
    InvalidInitialUserPassword,
    #[error("{parameter} is a first-bootstrap seed; use ALTER CLUSTER SET")]
    ClusterParameterSeedOnExistingCluster {
        parameter: nervix_models::ClusterParameterKey,
    },
    #[error("failed to build the Tokio runtime")]
    BuildRuntime,
    #[error(
        "failed to parse the client-session gRPC server's HTTP listen address \
         --client-session-grpc-server-http-listen-addr"
    )]
    ParseAddress,
    #[error(
        "failed to bind the client-session gRPC server's listen address \
         --client-session-grpc-server-http-listen-addr, or \
         --client-session-grpc-server-https-listen-addr in HTTPS mode"
    )]
    BindGrpcListenAddress,
    #[error("failed to parse the endpoint HTTP listen address --endpoint-http-listen-addr")]
    ParseHttpListenAddress,
    #[error("failed to bind the endpoint HTTP listen address --endpoint-http-listen-addr")]
    BindHttpListenAddress,
    #[error("failed to parse the endpoint HTTPS listen address --endpoint-https-listen-addr")]
    ParseHttpsListenAddress,
    #[error("failed to parse the observability listen address --observability-listen-addr")]
    ParseObservabilityListenAddress,
    #[error("failed to parse the trace collector endpoint --node-trace-export-otlp-endpoint")]
    ParseTraceCollectorEndpoint,
    #[error("failed to parse the web console listen address --web-console-listen-addr")]
    ParseWebConsoleListenAddress,
    #[error("failed to parse the web console advertise address --web-console-advertise-addr")]
    ParseWebConsoleAdvertiseAddress,
    #[error("failed to parse the web console HTTPS listen address --web-console-https-listen-addr")]
    ParseWebConsoleHttpsListenAddress,
    #[error("failed to bind the endpoint HTTPS listen address --endpoint-https-listen-addr")]
    BindHttpsListenAddress,
    #[error("failed to bind the observability listen address --observability-listen-addr")]
    BindObservabilityListenAddress,
    #[error("failed to bind the web console listen address --web-console-listen-addr")]
    BindWebConsoleListenAddress,
    #[error("failed to bind the web console HTTPS listen address --web-console-https-listen-addr")]
    BindWebConsoleHttpsListenAddress,
    #[error(
        "failed to parse the client-session gRPC server's HTTP advertise address \
         --client-session-grpc-server-http-advertise-addr"
    )]
    ParseGrpcAdvertiseAddress,
    #[error(
        "failed to parse the client-session gRPC server's HTTPS listen address \
         --client-session-grpc-server-https-listen-addr"
    )]
    ParseGrpcHttpsListenAddress,
    #[error(
        "failed to parse the client-session gRPC server's HTTPS advertise address \
         --client-session-grpc-server-https-advertise-addr"
    )]
    ParseGrpcHttpsAdvertiseAddress,
    #[error("failed to parse the interconnect listen address --interconnect-listen-addr")]
    ParseInterconnectListenAddress,
    #[error("failed to parse the interconnect advertise address --interconnect-advertise-addr")]
    ParseInterconnectAdvertiseAddress,
    #[error(
        "failed to derive the interconnect address from the client-session gRPC server's HTTP \
         listen address --client-session-grpc-server-http-listen-addr"
    )]
    DeriveInterconnectAddress,
    #[error("failed to build the advertised client url")]
    BuildClientAdvertiseUrl,
    #[error("failed to build the advertised web console url")]
    BuildConsoleAdvertiseUrl,
    #[error(
        "--client-session-grpc-server-transport-mode https requires \
         --client-session-grpc-server-https-listen-addr"
    )]
    MissingGrpcHttpsListenAddress,
    #[error(
        "--client-session-grpc-server-transport-mode https requires \
         --client-session-grpc-server-https-advertise-addr"
    )]
    MissingGrpcHttpsAdvertiseAddress,
    #[error(
        "--client-session-grpc-server-transport-mode https requires \
         --client-session-grpc-server-tls-cert"
    )]
    MissingGrpcTlsCertificate,
    #[error(
        "--client-session-grpc-server-transport-mode https requires \
         --client-session-grpc-server-tls-key"
    )]
    MissingGrpcTlsPrivateKey,
    #[error(
        "--client-session-grpc-server-tls-cert and --client-session-grpc-server-tls-key require \
         --client-session-grpc-server-transport-mode https"
    )]
    GrpcTlsRequiresHttps,
    #[error("the web console HTTPS listener requires its certificate --web-console-tls-cert")]
    MissingWebConsoleTlsCertificate,
    #[error("the web console HTTPS listener requires its private key --web-console-tls-key")]
    MissingWebConsoleTlsPrivateKey,
    #[error(
        "--web-console-tls-cert and --web-console-tls-key require --web-console-https-listen-addr"
    )]
    MissingWebConsoleHttpsListenAddress,
    #[error("failed to open registry")]
    OpenRegistry,
    #[error("failed to open resource store")]
    OpenResourceStore,
    #[error("failed to start consensus")]
    StartConsensus,
    #[error(
        "consensus storage shares the node database; recreate the node's stored state for the \
         dedicated consensus database layout"
    )]
    ConsensusStorageLayout,
    #[error("failed to open runtime state store")]
    OpenRuntimeState,
    #[error("failed to load interconnect tls configuration")]
    LoadInterconnectTls,
    #[error("failed to load gRPC tls configuration")]
    LoadGrpcTls,
    #[error("failed to load web console tls configuration")]
    LoadWebConsoleTls,
    #[error("failed to start interconnect transport")]
    StartInterconnect,
    #[error("failed to register an interconnect request handler")]
    RegisterInterconnectRequestHandler,
    #[error("failed to start cluster membership")]
    StartCluster,
    #[error("the startup preflight refused this node")]
    Preflight,
    #[error("this node was refused at join")]
    JoinRefused,
    #[error("failed to stop cluster membership")]
    ShutdownCluster,
    #[error("failed to close the node's stores")]
    CloseStores,
    #[error("invalid memory pressure configuration")]
    InvalidMemoryPressureConfig,
    #[error("invalid consensus capacities or deadlines")]
    InvalidConsensusOperations,
    #[error("invalid Raft timings")]
    InvalidRaftTimings,
    #[error("invalid membership settings")]
    InvalidMembershipSettings,
    #[error("invalid capacity settings")]
    InvalidCapacitySettings,
    #[error("invalid --node-tags")]
    InvalidNodeTags,
    #[error("invalid --cluster-id")]
    InvalidClusterId,
    #[error("the node stopped after a fatal failure")]
    FatalShutdown,
    #[error("invalid database capacity settings")]
    InvalidDatabaseSettings,
    #[error("invalid DNS settings")]
    InvalidDnsSettings,
    #[error("invalid interconnect settings")]
    InvalidTransportSettings,
    #[error("invalid execution capacity")]
    InvalidExecutionSettings,
    #[error("invalid operational node capabilities")]
    InvalidOperationalCapabilities,
    #[error("invalid trace export settings")]
    InvalidTraceExportSettings,
    #[error("invalid web console pacing")]
    InvalidWebConsoleSettings,
    #[error("invalid native runtime capacity")]
    InvalidRuntimeCapacity,
    #[error("invalid peer receive settings")]
    InvalidPeerReceiveSettings,
    #[error("invalid state inspection capabilities")]
    InvalidRuntimeSettings,
    #[error("invalid expression engine capabilities")]
    InvalidVmSettings,
    #[error("invalid connector host settings")]
    InvalidConnectorHostSettings,
    #[error("invalid WASM engine capabilities")]
    InvalidWasmEngineSettings,
    #[error("invalid UDF capabilities")]
    InvalidUdfSettings,
    #[error("failed to read the node settings")]
    ReadSettings,
    #[error("failed to initialize memory pressure monitor")]
    InitMemoryPressureMonitor,
    #[error("gRPC server failed")]
    Serve,
    #[error("failed to initialize tracing")]
    InitTracing,
    #[error("failed to register termination signal handlers")]
    RegisterTerminationSignals,
    #[cfg(feature = "deloxide")]
    #[error("failed to start the diagnostic node's deadlock diagnostics")]
    StartDeadlockDiagnostics,
    #[error("failed to start termination signal supervision")]
    SuperviseTerminationSignals,
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    #[error("failed to start process fatal shutdown supervision")]
    SuperviseFatalShutdown,
    #[cfg(not(any(feature = "loom", feature = "shuttle", feature = "turmoil")))]
    #[error("failed to install the process's panic endpoint")]
    InstallPanicEndpoint,
    #[error("the AWS-LC module this executable runs failed its verification")]
    CryptoModule,
    #[error("the task running the public listeners failed")]
    JoinPublicListeners,
    #[error(
        "the shutdown timeout passed, or a move failed, before this node's work moved to other \
         nodes: a cluster disruption"
    )]
    ShutdownDisrupted,
}
