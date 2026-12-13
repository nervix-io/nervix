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
    #[error("invalid --initial-user-password")]
    InvalidInitialUserPassword,
    #[error("{parameter} is a first-bootstrap seed; use ALTER CLUSTER SET")]
    ClusterParameterSeedOnExistingCluster {
        parameter: nervix_models::ClusterParameterKey,
    },
    #[error("failed to build the Tokio runtime")]
    BuildRuntime,
    #[error("failed to parse server address")]
    ParseAddress,
    #[error("failed to bind gRPC listen address")]
    BindGrpcListenAddress,
    #[error("failed to parse the endpoint HTTP listen address --endpoint-http-listen-addr")]
    ParseHttpListenAddress,
    #[error("failed to bind the endpoint HTTP listen address --endpoint-http-listen-addr")]
    BindHttpListenAddress,
    #[error("failed to parse the endpoint HTTPS listen address --endpoint-https-listen-addr")]
    ParseHttpsListenAddress,
    #[error("failed to parse observability listen address")]
    ParseObservabilityListenAddress,
    #[error("failed to parse the trace collector endpoint --node-trace-export-otlp-endpoint")]
    ParseTraceCollectorEndpoint,
    #[error("failed to parse web console listen address")]
    ParseWebConsoleListenAddress,
    #[error("failed to parse web console https listen address")]
    ParseWebConsoleHttpsListenAddress,
    #[error("failed to bind the endpoint HTTPS listen address --endpoint-https-listen-addr")]
    BindHttpsListenAddress,
    #[error("failed to bind observability listen address")]
    BindObservabilityListenAddress,
    #[error("failed to bind web console listen address")]
    BindWebConsoleListenAddress,
    #[error("failed to bind web console https listen address")]
    BindWebConsoleHttpsListenAddress,
    #[error("failed to parse gRPC advertise address")]
    ParseGrpcAdvertiseAddress,
    #[error("failed to parse gRPC https listen address")]
    ParseGrpcHttpsListenAddress,
    #[error("failed to parse gRPC https advertise address")]
    ParseGrpcHttpsAdvertiseAddress,
    #[error("failed to parse interconnect listen address")]
    ParseInterconnectListenAddress,
    #[error("failed to parse interconnect advertise address")]
    ParseInterconnectAdvertiseAddress,
    #[error("failed to derive interconnect address from gRPC address")]
    DeriveInterconnectAddress,
    #[error("failed to build the advertised client url")]
    BuildClientAdvertiseUrl,
    #[error("failed to build the advertised web console url")]
    BuildConsoleAdvertiseUrl,
    #[error("gRPC https mode requires an https listen address")]
    MissingGrpcHttpsListenAddress,
    #[error("gRPC https mode requires an https advertise address")]
    MissingGrpcHttpsAdvertiseAddress,
    #[error("gRPC https mode requires a TLS certificate")]
    MissingGrpcTlsCertificate,
    #[error("gRPC https mode requires a TLS private key")]
    MissingGrpcTlsPrivateKey,
    #[error("gRPC TLS certificate/key requires https mode")]
    GrpcTlsRequiresHttps,
    #[error("web console https listener requires a TLS certificate")]
    MissingWebConsoleTlsCertificate,
    #[error("web console https listener requires a TLS private key")]
    MissingWebConsoleTlsPrivateKey,
    #[error("web console TLS certificate/key requires an https listen address")]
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
    #[error("the gossip server stopped")]
    GossipStopped,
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
