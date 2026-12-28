//! Production TLS and HTTP/2 exchanges over Turmoil TCP and DNS.
//!
//! Layer: test harness outside the product layer order.
//!
//! - **Owns.** Bounded typed handlers, Arrow fixtures, host synchronization, and transport tests.
//! - **Depends on.** The production interconnect API, Turmoil, and the simulation runner.
//! - **Must not know.** Server graphs, persistent stores, gossip, or external connectors.

use std::{
    collections::BTreeSet,
    io,
    io::Cursor,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    time::{Duration, SystemTime},
};

use arrow_array::{Int32Array, RecordBatch};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{CapacityWaits, DataKind, Executor, MemoryClass};
use nervix_interconnect::{
    BootstrapExpectation, ConnectionFailureReason, ControlEnvelope, Envelope, IncomingEnvelopes,
    InterconnectRequest, JoinTerms, OfferedCheckpoint, PeerResolver, PeerTarget, PoolClass,
    RelayDelivery, RelayPayload, RemoteOperationFailure, RemoteOperationSubject, RequestError,
    RequestSubquota, RuntimeState, StateCheckpointAvailable, StatePlacementEnvelope,
    StateReplicationAck, StateSnapshotEnvelope, StateSyncRequest, StateSyncResponse,
    TlsConfigBundle, Transport, TransportClock, TransportEntropy, TransportError,
    TransportIdentity, TransportOptions,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName, ModelKind, ModelName,
    NodeEndpoint, PrerequisiteTimings, RaftLogDurability, RelayName, RemoteAckRegistration,
    SchemaFingerprint, WasmStateGeneration,
};
use nervix_primitives::sync::{StdArc, watch};
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
    SanType, date_time_ymd,
};
use rkyv::{Archive, Deserialize, Serialize};

use super::{
    runner::{
        HostSupervisor, NetworkParameters, SemanticTrace, SimulatedEntropy, SimulationBounds,
        SimulationConfig, SimulationError, Topology,
    },
    scenario::{Scenario, ScenarioRun},
    utc::{ClockSkew, SimulatedUtc},
};

mod backup;
#[path = "branch_ownership.rs"]
mod branch_ownership;
#[path = "transport/infrastructure.rs"]
mod infrastructure;
mod isolation;
mod prerequisites;
mod relay;

#[path = "capabilities.rs"]
mod capabilities;
#[path = "client_endpoints.rs"]
mod client_endpoints;
#[path = "connection_replacement.rs"]
mod connection_replacement;
#[path = "delayed_link.rs"]
mod delayed_link;
#[path = "entity_drop.rs"]
mod entity_drop;
#[path = "handoff_releases.rs"]
mod handoff_releases;
#[path = "link_state.rs"]
mod link_state;
#[path = "local_credentials.rs"]
mod local_credentials;
#[path = "materialized.rs"]
mod materialized;
#[path = "node_loss.rs"]
mod node_loss;
#[path = "parameters.rs"]
mod parameters;
#[path = "partition_claims.rs"]
mod partition_claims;
#[path = "process_target.rs"]
mod process_target;
#[path = "processor_claims.rs"]
mod processor_claims;
#[path = "progress.rs"]
mod progress;
#[path = "stop.rs"]
mod stop;

const CLUSTER: &str = "simulated";
const PORT: u16 = 7443;
const HOST_DEADLINE: Duration = Duration::from_secs(20);

/// The longest liveness takes to end a connection whose peer stopped answering: one ping interval
/// until the next ping, and that ping's timeout.
fn liveness_bound(transport: &Transport) -> Duration {
    let liveness = transport.liveness();
    liveness.ping_interval() + liveness.ping_timeout()
}

/// The ceiling a simulated host gives its transport's teardown: the host deadline from now, so a
/// stream a check still holds is cut instead of holding the run past its bound.
fn teardown_ceiling() -> Option<nervix_interconnect::ExchangeDeadline> {
    Some(nervix_interconnect::ExchangeDeadline::OperationCeiling(
        nervix_primitives::time::Instant::now() + HOST_DEADLINE,
    ))
}

/// The join terms every fixture host brings unless a scenario gives it others, so their
/// handshakes accept each other.
fn fixture_join_terms() -> JoinTerms {
    JoinTerms {
        durability: RaftLogDurability::FsyncEveryAppend,
        timings: PrerequisiteTimings {
            raft_heartbeat_interval: Duration::from_millis(250),
            gossip_interval: Duration::from_millis(500),
            clock_skew_tolerance: Duration::from_millis(500),
        },
    }
}

#[derive(Clone)]
struct Credentials {
    ca: String,
    certificate: String,
    key: String,
}

impl Credentials {
    fn bundle(&self) -> TlsConfigBundle {
        TlsConfigBundle::from_pem(
            self.ca.as_bytes(),
            self.certificate.as_bytes(),
            self.key.as_bytes(),
            TransportClock::from_provider(StdArc::new(SimulatedUtc::new(ClockSkew::Exact))),
        )
        .assured("fixture certificates are valid at the simulated epoch")
    }
}

struct Authority {
    certificate: rcgen::Certificate,
    key: KeyPair,
}

impl Authority {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
        ];
        params.not_before = date_time_ymd(2027, 1, 1);
        params.not_after = date_time_ymd(2028, 1, 1);
        let key = KeyPair::generate().assured("fixture CA key generation succeeds");
        let certificate = params
            .self_signed(&key)
            .assured("fixture CA self-signature succeeds");
        Self { certificate, key }
    }

    fn issue(&self, name: &str) -> Credentials {
        self.issue_for(CLUSTER, name, name)
    }

    /// Credentials for node `node` of `cluster` serving the simulated host `host`.
    fn issue_for(&self, cluster: &str, node: &str, host: &str) -> Credentials {
        let mut params = CertificateParams::new(vec![host.to_string()])
            .assured("fixture DNS names are valid SANs");
        params.subject_alt_names.push(SanType::URI(
            format!("nervix://cluster/{cluster}/node/{node}")
                .try_into()
                .assured("fixture identity URI is valid"),
        ));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        params.not_before = date_time_ymd(2027, 1, 1);
        params.not_after = date_time_ymd(2028, 1, 1);
        let key = KeyPair::generate().assured("fixture node key generation succeeds");
        let certificate = params
            .signed_by(&key, &self.certificate, &self.key)
            .assured("fixture CA signs the node certificate");
        Credentials {
            ca: self.certificate.pem(),
            certificate: certificate.pem(),
            key: key.serialize_pem(),
        }
    }
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BatchRequest {
    ipc: Vec<u8>,
}

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BatchResponse {
    #[rkyv(with = nervix_models::CountAsU64)]
    rows: usize,
    peer: ClusterNodeName,
}

impl InterconnectRequest for BatchRequest {
    type Response = BatchResponse;

    const NAME: &'static str = "simulation_arrow_batch";
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct LivenessRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct LivenessResponse {
    peer: ClusterNodeName,
}

impl InterconnectRequest for LivenessRequest {
    type Response = LivenessResponse;

    const NAME: &'static str = "simulation_liveness";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Liveness;
}

#[derive(Clone, Copy, Debug, Archive, Serialize, Deserialize)]
enum RemoteFailureCase {
    Rejected,
    Unavailable,
    NotReady,
    Failed,
}

impl RemoteFailureCase {
    fn failure(self, subject: RemoteOperationSubject) -> RemoteOperationFailure {
        match self {
            Self::Rejected => RemoteOperationFailure::rejected(subject),
            Self::Unavailable => RemoteOperationFailure::unavailable(subject),
            Self::NotReady => RemoteOperationFailure::not_ready(subject),
            Self::Failed => RemoteOperationFailure::failed(subject, "fixture operation failed"),
        }
    }
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct RemoteFailureProbe {
    case: RemoteFailureCase,
}

impl InterconnectRequest for RemoteFailureProbe {
    type Response = Result<(), RemoteOperationFailure>;

    const NAME: &'static str = "simulation_remote_failure_class";
    const CLASS: PoolClass = PoolClass::Management;
}

/// The admission `registrar` hands out under `ack_id`. Fixtures choose their acknowledgement
/// identities, and every one names the first run of its registering node.
fn fixture_registration(ack_id: u64, registrar: &Transport) -> RemoteAckRegistration {
    RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(
            registrar.node_id().clone(),
            ClusterNodeIncarnation::new(1),
        ),
    }
}

fn arrow_batch() -> Vec<u8> {
    let schema = StdArc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let values = StdArc::new(Int32Array::from(vec![7, 11, 13]));
    let batch = RecordBatch::try_new(schema.clone(), vec![values])
        .assured("fixture column matches its declared Arrow schema");
    let mut bytes = Vec::new();
    let mut writer =
        StreamWriter::try_new(&mut bytes, &schema).assured("fixture Arrow schema can be encoded");
    writer.write(&batch).assured("fixture batch can be encoded");
    writer.finish().assured("fixture IPC stream can finish");
    bytes
}

fn decode_arrow(ipc: &[u8]) -> usize {
    let mut reader = StreamReader::try_new(Cursor::new(ipc), None)
        .assured("the fixture IPC stream has a valid header");
    let batch = reader
        .next()
        .assured("the fixture IPC stream contains one batch")
        .assured("the fixture IPC batch is valid");
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .assured("the fixture Arrow field is Int32");
    // Failure records never hold payload values, so the comparison does not print them.
    assert!(
        values.values() == &[7, 11, 13],
        "the decoded Arrow column differs from the fixture batch"
    );
    assert!(reader.next().is_none());
    batch.num_rows()
}

fn config(seed: u64) -> SimulationConfig {
    SimulationConfig {
        seed,
        epoch: SystemTime::UNIX_EPOCH + Duration::from_secs(1_799_971_200),
        topology: Topology::Ipv4,
        network: NetworkParameters::LOSSLESS,
        bounds: SimulationBounds {
            simulated_duration: Duration::from_secs(30),
            tick: Duration::from_millis(1),
            max_steps: NonZeroUsize::new(50_000).assured("the fixture step limit is nonzero"),
            wall_duration: Duration::from_secs(90),
        },
    }
}

async fn bind_with_incoming(
    name: &'static str,
    credentials: Credentials,
    seed: u64,
) -> (Transport, IncomingEnvelopes) {
    bind_with_incoming_options(name, credentials, seed, TransportOptions::default()).await
}

async fn bind_with_incoming_options(
    name: &'static str,
    credentials: Credentials,
    seed: u64,
    options: TransportOptions,
) -> (Transport, IncomingEnvelopes) {
    bind_with_incoming_on(name, credentials, seed, options, Executor::default()).await
}

/// Binds a transport whose admissions, a relay grant's reservation included, go through
/// `executor`, which the caller keeps to fill or observe.
async fn bind_with_incoming_on(
    name: &'static str,
    credentials: Credentials,
    seed: u64,
    mut options: TransportOptions,
    executor: Executor,
) -> (Transport, IncomingEnvelopes) {
    let entropy = SimulatedEntropy::new(seed, name);
    options.entropy = TransportEntropy::from_source(move || entropy.next_u64());
    Transport::bind(
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, PORT)),
        TransportIdentity {
            cluster_id: CLUSTER.to_string(),
            node_id: ClusterNodeName::parse(name).assured("fixture node name is valid"),
            advertised_host: name.to_string(),
            join_terms: fixture_join_terms(),
        },
        credentials.bundle(),
        options,
        executor,
        PeerResolver::simulated(),
    )
    .await
    .assured("fixture transport binds on its simulated host")
}

async fn bind(name: &'static str, credentials: Credentials, seed: u64) -> Transport {
    let (transport, _incoming) = bind_with_incoming(name, credentials, seed).await;
    transport
}

async fn wait_for(signal: &mut watch::Receiver<bool>) {
    if !*signal.borrow() {
        nervix_primitives::time::timeout(HOST_DEADLINE, signal.changed())
            .await
            .assured("peer announces readiness within the simulated deadline")
            .assured("the fixture sender remains alive until the peer is ready");
    }
}

async fn wait_for_count(signal: &mut watch::Receiver<usize>, expected: usize) {
    nervix_primitives::time::timeout(HOST_DEADLINE, async {
        while *signal.borrow() < expected {
            nervix_primitives::task::consume_budget().await;
            signal.changed().await.assured("fixture hosts remain alive");
        }
    })
    .await
    .assured("fixture hosts finish within the simulated deadline");
}

/// Register `name` at its advertised endpoint, so every connection attempt resolves the simulated
/// host name again, as production resolves a peer's advertised host.
async fn register_peer(transport: &Transport, name: &str) {
    transport.register_outbound_target(
        ClusterNodeName::parse(name).assured("fixture node name is valid"),
        NodeEndpoint::new(name, PORT),
    );
}

fn state_frame_placement(generation: u64) -> StatePlacementEnvelope {
    StatePlacementEnvelope {
        domain: DomainName::parse("simulated").assured("fixture domain is valid"),
        state: RuntimeState::WasmProcessor {
            schema: SchemaFingerprint::from_digest([7; 32]),
            generation: WasmStateGeneration::try_from(generation)
                .assured("fixture generations are positive"),
        },
        kind: ModelKind::WasmProcessor,
        identifier: ModelName::parse("guest").assured("fixture processor is valid"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: nervix_models::RemoteBranchKey::Unparametrized,
    }
}

#[test]
fn production_transport_exchanges_typed_arrow_batch_and_state_frames_over_simulated_tcp() {
    let scenario = Scenario {
        name: "typed Arrow exchange",
        fault_plan: "none; the server rebinds its listener, then the client sends a typed Arrow \
                     request, an Arrow relay and generation-qualified state replication frames",
        seeds: &[49],
    };
    scenario.check(config, exchange_typed_arrow_batch);
}

fn exchange_typed_arrow_batch(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let client_seed = seed
        .checked_add(1)
        .assured("fixture seeds are below u64::MAX");
    let server_trace = run.trace();
    let client_trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let server_credentials = server_credentials.clone();
            let ready_tx = ready_tx.clone();
            let done_rx = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let first = bind("server", server_credentials.clone(), seed).await;
                    first.shutdown(teardown_ceiling()).await;
                    let (server, mut incoming) =
                        bind_with_incoming("server", server_credentials, seed).await;
                    server
                        .register_handler::<BatchRequest, _, _>(|context, request| async move {
                            BatchResponse {
                                rows: decode_arrow(&request.ipc),
                                peer: context.peer_node_id().clone(),
                            }
                        })
                        .assured("fixture handler is registered once");
                    server
                        .register_handler::<StateSyncRequest, _, _>(|context, request| async move {
                            assert_eq!(context.peer_node_id().as_str(), "client");
                            assert_eq!(
                                request.after,
                                Some(nervix_models::CheckpointRevision::new(
                                    nervix_models::CheckpointLineage::new(0),
                                    0,
                                ))
                            );
                            assert!(
                                request.placement == state_frame_placement(1)
                                    || request.placement == state_frame_placement(2)
                            );
                            StateSyncResponse {
                                result: Ok(Some(StateSnapshotEnvelope {
                                    lineage: nervix_models::CheckpointLineage::new(0),
                                    lsm: 1,
                                    length: 1,
                                    digest: *blake3::hash(&[7]).as_bytes(),
                                })),
                            }
                        })
                        .assured("state synchronization handler registers once");
                    server.replace_live_nodes(&BTreeSet::from([
                        ClusterNodeName::parse("client").assured("fixture node name is valid"),
                        ClusterNodeName::parse("server").assured("fixture node name is valid"),
                    ]));
                    ready_tx.send_replace(true);
                    let received = nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                        .await
                        .assured("the relay reaches the server within the simulated deadline")
                        .assured("the relay receiver stays open");
                    assert_eq!(
                        received.peer_node_id,
                        ClusterNodeName::parse("client").assured("fixture node name is valid")
                    );
                    let Envelope::RelayPayload(payload) = received.envelope else {
                        panic!("the relay channel must carry the Arrow payload");
                    };
                    assert_eq!(decode_arrow(&payload.batch_ipc), 3);
                    received
                        .relay_admission
                        .assured("a received relay has an admission token")
                        .admit();
                    trace.record("server", "Arrow relay from the client admitted");
                    let mut expected = Vec::new();
                    for generation in [1, 2] {
                        expected.push((state_frame_placement(generation), false));
                        expected.push((state_frame_placement(generation), true));
                    }
                    for _ in 0..4 {
                        let received =
                            nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                                .await
                                .assured("a state frame arrives before the simulated deadline")
                                .assured("the frame receiver remains open");
                        assert_eq!(received.peer_node_id.as_str(), "client");
                        let (placement, announced, lsm) = match received.envelope {
                            Envelope::Control(ControlEnvelope::StateReplicationAck(ack)) => {
                                (ack.placement, false, ack.lsm)
                            }
                            Envelope::Control(ControlEnvelope::StateCheckpointAvailable(
                                checkpoint,
                            )) => (checkpoint.placement, true, checkpoint.checkpoint.lsm()),
                            other => {
                                panic!("expected a state-replication frame, received {other:?}")
                            }
                        };
                        assert_eq!(lsm, 1);
                        let index = expected
                            .iter()
                            .position(|candidate| candidate == &(placement.clone(), announced))
                            .assured(
                                "each current generation and frame kind is delivered exactly once",
                            );
                        expected.remove(index);
                    }
                    assert!(expected.is_empty());
                    trace.record(
                        "server",
                        "authenticated state frame placements and generations retained",
                    );

                    let mut done = done_rx;
                    wait_for(&mut done).await;
                    server.shutdown(teardown_ceiling()).await;
                    Ok::<(), std::io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count
                        .checked_add(1)
                        .assured("only two fixture hosts finish");
                });
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let client_credentials = client_credentials.clone();
            let ready_rx = ready_rx.clone();
            let done_tx = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind("client", client_credentials, client_seed).await;
                    client.replace_live_nodes(&BTreeSet::from([
                        ClusterNodeName::parse("client").assured("fixture node name is valid"),
                        ClusterNodeName::parse("server").assured("fixture node name is valid"),
                    ]));
                    let mut ready = ready_rx;
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    let server =
                        ClusterNodeName::parse("server").assured("fixture node name is valid");
                    let response = client
                        .request(&server, BatchRequest { ipc: arrow_batch() })
                        .await
                        .assured("production TLS and HTTP/2 exchange succeeds");
                    assert_eq!(response.rows, 3);
                    assert_eq!(response.peer, *client.node_id());
                    trace.record("client", "typed Arrow request answered");
                    let batch_ipc = Executor::default()
                        .try_charge_owned(DataKind::Transfer, arrow_batch())
                        .assured("the Arrow fixture fits the node's total");
                    let relay = RelayPayload {
                        ack_timing: nervix_models::RemoteAckTiming::default(),
                        decoded_bytes: 0,
                        delivery: RelayDelivery {
                            channel_incarnation: [49; 16],
                            sequence: 0,
                        },
                        route: nervix_interconnect::RelayPayloadRoute::Routed(
                            nervix_interconnect::RelayMessagePosition::new([1; 16], 0),
                        ),
                        domain: DomainName::parse("simulated").assured("fixture domain is valid"),
                        relay: RelayName::parse("records").assured("fixture relay is valid"),
                        unit: nervix_models::Unit::SINGLE,
                        branch: None,
                        key: nervix_models::RemoteBranchKey::Unparametrized,
                        batch_ipc,
                        metadata: Vec::new(),
                        acks: Vec::new(),
                        admission: Some(fixture_registration(49, &client)),
                    };
                    client
                        .send(&server, Envelope::RelayPayload(relay))
                        .await
                        .assured("the production relay transfers the Arrow IPC batch");
                    trace.record("client", "Arrow relay transferred");
                    for generation in [1, 2] {
                        let placement = state_frame_placement(generation);
                        let snapshot = client
                            .request(
                                &server,
                                StateSyncRequest {
                                    placement: placement.clone(),
                                    after: Some(nervix_models::CheckpointRevision::new(
                                        nervix_models::CheckpointLineage::new(0),
                                        0,
                                    )),
                                },
                            )
                            .await
                            .assured(
                                "a typed synchronization request reaches its production handler",
                            );
                        assert_eq!(
                            snapshot.result,
                            Ok(Some(StateSnapshotEnvelope {
                                lineage: nervix_models::CheckpointLineage::new(0),
                                lsm: 1,
                                length: 1,
                                digest: *blake3::hash(&[7]).as_bytes(),
                            }))
                        );
                        client
                            .send(
                                &server,
                                Envelope::Control(ControlEnvelope::StateReplicationAck(
                                    StateReplicationAck {
                                        lineage: nervix_models::CheckpointLineage::new(0),
                                        placement: placement.clone(),
                                        lsm: 1,
                                    },
                                )),
                            )
                            .await
                            .assured("a typed state acknowledgement transfers");
                        client
                            .send(
                                &server,
                                Envelope::Control(ControlEnvelope::StateCheckpointAvailable(
                                    StateCheckpointAvailable {
                                        placement,
                                        checkpoint: OfferedCheckpoint::Revision(
                                            nervix_models::CheckpointRevision::new(
                                                nervix_models::CheckpointLineage::new(0),
                                                1,
                                            ),
                                        ),
                                    },
                                )),
                            )
                            .await
                            .assured("a typed checkpoint announcement transfers");
                    }
                    trace.record("client", "typed state requests and frames transferred");

                    done_tx.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), std::io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count
                        .checked_add(1)
                        .assured("only two fixture hosts finish");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            wait_for_count(&mut finished, 2).await;
            Ok(())
        });
    })
}

async fn serve_peer(
    name: &'static str,
    credentials: Credentials,
    seed: u64,
    ready: watch::Sender<usize>,
    mut done: watch::Receiver<bool>,
) -> Result<(), std::io::Error> {
    let server = bind(name, credentials, seed).await;
    server
        .register_handler::<BatchRequest, _, _>(|context, request| async move {
            BatchResponse {
                rows: decode_arrow(&request.ipc),
                peer: context.peer_node_id().clone(),
            }
        })
        .assured("each fixture transport registers one typed handler");
    server
        .register_handler::<RemoteFailureProbe, _, _>(|_, request| async move {
            let domain = DomainName::parse("simulated").assured("fixture domain is valid");
            let subject = RemoteOperationSubject::domain(&domain);
            Err(request.case.failure(subject))
        })
        .assured("each fixture transport registers the remote failure probe");
    let live = ["client", "server", "third"]
        .into_iter()
        .map(|name| ClusterNodeName::parse(name).assured("fixture node names are valid"))
        .collect::<BTreeSet<_>>();
    server.replace_live_nodes(&live);
    ready.send_modify(|count| {
        *count = count
            .checked_add(1)
            .assured("only two fixture peers signal readiness");
    });
    wait_for(&mut done).await;
    server.shutdown(teardown_ceiling()).await;
    Ok(())
}

#[test]
fn multiple_peers_keep_remote_failure_classes_and_reject_invalid_authentication() {
    let scenario = Scenario {
        name: "multiple authenticated peers preserve remote failure classes",
        fault_plan: "none; the client exchanges typed responses with two peers, then dials one \
                     under a DNS identity its certificate does not name",
        seeds: &[57],
    };
    scenario.check(config, exchange_with_multiple_peers);
}

fn exchange_with_multiple_peers(run: ScenarioRun) -> Result<(), SimulationError> {
    let server_seed = run.seed();
    let third_seed = server_seed
        .checked_add(1)
        .assured("fixture seeds are below u64::MAX");
    let client_seed = server_seed
        .checked_add(2)
        .assured("fixture seeds are below u64::MAX");
    let client_trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let third_credentials = authority.issue("third");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(0_usize);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_ready = ready_tx.clone();
        let server_done = done_rx.clone();
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = server_ready.clone();
            let done = server_done.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(serve_peer("server", credentials, server_seed, ready, done)).await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("only three fixture hosts finish");
                });
                result
            }
        });
        let third_ready = ready_tx.clone();
        let third_done = done_rx.clone();
        let third_finished = finished_tx.clone();
        simulation.host("third", move || {
            let credentials = third_credentials.clone();
            let ready = third_ready.clone();
            let done = third_done.clone();
            let finished = third_finished.clone();
            async move {
                let result = HostSupervisor::run(serve_peer("third", credentials, third_seed, ready, done)).await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("only three fixture hosts finish");
                });
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let ready = ready_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind("client", credentials, client_seed).await;
                    let live = ["client", "server", "third"]
                        .into_iter()
                        .map(|name| {
                            ClusterNodeName::parse(name).assured("fixture node names are valid")
                        })
                        .collect::<BTreeSet<_>>();
                    client.replace_live_nodes(&live);
                    let mut ready = ready;
                    wait_for_count(&mut ready, 2).await;
                    for name in ["server", "third"] {
                        nervix_primitives::task::consume_budget().await;
                        register_peer(&client, name).await;
                        let node =
                            ClusterNodeName::parse(name).assured("fixture node name is valid");
                        let response = client
                            .request(&node, BatchRequest { ipc: arrow_batch() })
                            .await
                            .assured("typed Arrow exchange succeeds with each peer");
                        assert_eq!(response.rows, 3);
                        assert_eq!(response.peer, *client.node_id());
                        for case in [
                            RemoteFailureCase::Rejected,
                            RemoteFailureCase::Unavailable,
                            RemoteFailureCase::NotReady,
                            RemoteFailureCase::Failed,
                        ] {
                            nervix_primitives::task::consume_budget().await;
                            let response = client
                                .request(&node, RemoteFailureProbe { case })
                                .await
                                .assured("the authenticated remote failure response arrives");
                            let Err(failure) = response else {
                                panic!("the probe must return a remote failure");
                            };
                            let subject = match (case, failure) {
                                (
                                    RemoteFailureCase::Rejected,
                                    RemoteOperationFailure::Rejected { subject },
                                )
                                | (
                                    RemoteFailureCase::Unavailable,
                                    RemoteOperationFailure::Unavailable { subject },
                                )
                                | (
                                    RemoteFailureCase::NotReady,
                                    RemoteOperationFailure::NotReady { subject },
                                )
                                | (
                                    RemoteFailureCase::Failed,
                                    RemoteOperationFailure::Failed { subject, .. },
                                ) => subject,
                                (case, failure) => {
                                    panic!("{name} returned {failure:?} for {case:?}")
                                }
                            };
                            let domain =
                                DomainName::parse("simulated").assured("fixture domain is valid");
                            assert_eq!(subject, RemoteOperationSubject::domain(&domain));
                        }
                        trace.record("client", format!("typed Arrow exchange with {name}"));
                        trace.record("client", format!("typed failure classes from {name}"));
                    }
                    let target = client
                        .resolve(&NodeEndpoint::new("server", PORT))
                        .await
                        .assured("simulated DNS resolves the server")
                        .into_iter()
                        .next()
                        .assured("simulated DNS returned an address");
                    let invalid = PeerTarget::new(target.addr, "incorrect-host");
                    let bootstrap =
                        client.bootstrap_target(invalid, BootstrapExpectation::AnyMember);
                    let error = match bootstrap.await {
                        Ok(_) => panic!("the certificate must reject an unrelated DNS identity"),
                        Err(error) => error,
                    };
                    assert!(
                        matches!(error.current_context(), TransportError::Io(io_error) if io_error.kind() == io::ErrorKind::InvalidData),
                        "{error:?}"
                    );
                    trace.record("client", "certificate rejected an unrelated DNS identity");
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), std::io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("only three fixture hosts finish");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            wait_for_count(&mut finished, 3).await;
            Ok(())
        });
    })
}

#[derive(Clone, Copy, Debug)]
enum NetworkFault {
    PartitionBeforeConnect,
    AsymmetricBeforeConnect,
    HeldExchange,
    PartitionedExchange,
    AsymmetricEstablished,
}

impl NetworkFault {
    fn name(self) -> &'static str {
        match self {
            Self::PartitionBeforeConnect => "partition before connect",
            Self::AsymmetricBeforeConnect => "one-way partition before connect",
            Self::HeldExchange => "held authenticated exchange",
            Self::PartitionedExchange => "partitioned authenticated exchange",
            Self::AsymmetricEstablished => "one-way loss after authenticated exchange",
        }
    }

    fn plan(self) -> &'static str {
        match self {
            Self::PartitionBeforeConnect => {
                "partition client and server before the first dial for twelve simulated seconds of \
                 failed setup, then repair and reconnect"
            }
            Self::AsymmetricBeforeConnect => {
                "drop server-to-client messages before the first dial for twelve simulated \
                 seconds, then repair that direction and reconnect"
            }
            Self::HeldExchange => {
                "after one authenticated exchange, hold client-server messages past a one-second \
                 liveness and a two-second request deadline, then release them"
            }
            Self::PartitionedExchange => {
                "after one authenticated exchange, partition client and server past both \
                 deadlines, then repair and recover without replacing either process"
            }
            Self::AsymmetricEstablished => {
                "after one authenticated exchange, drop client-to-server packets past both \
                 deadlines, then repair and recover without replacing either process"
            }
        }
    }

    /// The committed regression seeds.
    fn seeds(self) -> &'static [u64] {
        match self {
            Self::PartitionBeforeConnect => &[61],
            Self::AsymmetricBeforeConnect => &[62],
            Self::HeldExchange => &[63],
            Self::PartitionedExchange => &[64],
            Self::AsymmetricEstablished => &[65],
        }
    }

    fn install(self, simulation: &mut turmoil::Sim<'_>) {
        match self {
            Self::PartitionBeforeConnect => simulation.partition("client", "server"),
            Self::AsymmetricBeforeConnect => simulation.partition_oneway("server", "client"),
            Self::HeldExchange | Self::PartitionedExchange | Self::AsymmetricEstablished => {}
        }
    }

    fn repair(self) {
        match self {
            Self::PartitionBeforeConnect | Self::PartitionedExchange => {
                turmoil::repair("client", "server");
            }
            Self::AsymmetricBeforeConnect => {
                turmoil::repair_oneway("server", "client");
            }
            Self::AsymmetricEstablished => {
                turmoil::repair_oneway("client", "server");
            }
            Self::HeldExchange => turmoil::release("client", "server"),
        }
    }
}

async fn wait_for_connection(transport: &Transport, peer: &ClusterNodeName) {
    nervix_primitives::time::timeout(HOST_DEADLINE, async {
        while !transport.is_connected_to(peer) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("the repaired peer becomes transport-ready within the simulated deadline");
}

fn assert_bounded(transport: &Transport) {
    let snapshot = transport.snapshot();
    let connections: usize = snapshot.connections.iter().flatten().sum();
    assert!(
        connections <= 12,
        "one peer has at most six connections in each direction: {snapshot:?}"
    );
    assert!(
        snapshot
            .pending_operations
            .iter()
            .flatten()
            .all(|count| *count <= 1)
    );
    let failures: u64 = snapshot.counters.connection_failures.iter().flatten().sum();
    assert!(
        failures < 100,
        "bounded backoff prevents a retry storm: {snapshot:?}"
    );
    let tcp_streams = turmoil::established_tcp_stream_count();
    assert!(
        tcp_streams <= 64,
        "simulated TCP streams grew without bound: {tcp_streams}"
    );
    let tasks = nervix_primitives::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();
    assert!(
        tasks <= 128,
        "the simulated host accumulated {tasks} live tasks"
    );
}

async fn assert_liveness(transport: &Transport, peer: &ClusterNodeName) {
    let response = transport
        .request(peer, LivenessRequest)
        .await
        .assured("the authenticated peer answers the liveness probe");
    assert_eq!(response.peer, *transport.node_id());
}

async fn wait_for_liveness_recovery(transport: &Transport, peer: &ClusterNodeName) {
    let recovered = nervix_primitives::time::timeout(Duration::from_secs(55), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            match transport
                .request_by(peer, LivenessRequest, probe_deadline(transport))
                .await
            {
                Ok(response) => {
                    assert_eq!(response.peer, *transport.node_id());
                    break;
                }
                Err(_) => nervix_primitives::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await;
    assert!(
        recovered.is_ok(),
        "the repaired peer did not respond within 55 simulated seconds: {:?}",
        transport.snapshot()
    );
}

/// The deadline of one application-health probe that starts now: the probe timeout the
/// transport's liveness policy sets, the protocol timer production probes carry.
fn probe_deadline(transport: &Transport) -> nervix_interconnect::ExchangeDeadline {
    nervix_interconnect::ExchangeDeadline::Protocol(
        nervix_primitives::time::Instant::now() + transport.liveness().probe_timeout(),
    )
}

async fn assert_liveness_timeout(transport: &Transport, peer: &ClusterNodeName) {
    let started = turmoil::elapsed();
    let probe_timeout = transport.liveness().probe_timeout();
    let error = match transport
        .request_by(peer, LivenessRequest, probe_deadline(transport))
        .await
    {
        Ok(_) => panic!("disrupted liveness traffic must expire"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.current_context(),
            RequestError::DeadlinePassed {
                deadline: nervix_interconnect::ExchangeDeadlineKind::Protocol,
                ..
            }
        ),
        "{error:?}"
    );
    assert!(turmoil::elapsed() >= started + probe_timeout);
}

async fn assert_stopped(transport: &Transport) {
    assert_eq!(transport.active_outbound_connections().await, 0);
    let snapshot = transport.snapshot();
    assert!(
        snapshot
            .connections
            .iter()
            .flatten()
            .all(|count| *count == 0)
    );
    assert!(
        snapshot
            .pending_operations
            .iter()
            .flatten()
            .all(|count| *count == 0)
    );
    assert!(snapshot.leased_streams.iter().all(|count| *count == 0));
}

async fn bind_fault_server(credentials: Credentials, seed: u64) -> Transport {
    let server = bind("server", credentials, seed).await;
    server
        .register_handler::<BatchRequest, _, _>(|context, request| async move {
            BatchResponse {
                rows: decode_arrow(&request.ipc),
                peer: context.peer_node_id().clone(),
            }
        })
        .assured("the fixture handler is registered once per listener");
    server
        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
            LivenessResponse {
                peer: context.peer_node_id().clone(),
            }
        })
        .assured("the fixture liveness handler is registered once per listener");
    server.replace_live_nodes(&BTreeSet::from([
        ClusterNodeName::parse("client").assured("fixture node name is valid"),
        ClusterNodeName::parse("server").assured("fixture node name is valid"),
    ]));
    server
}

fn fault_config(seed: u64) -> SimulationConfig {
    let mut scenario_config = config(seed);
    scenario_config.bounds.simulated_duration = Duration::from_secs(85);
    scenario_config.bounds.max_steps =
        NonZeroUsize::new(100_000).assured("the extended fault step limit is nonzero");
    scenario_config
}

fn exercise_fault(fault: NetworkFault, run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let event_trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind_fault_server(credentials, seed).await;
                    ready.send_replace(true);
                    let completed = async {
                        while !*done.borrow() {
                            nervix_primitives::task::consume_budget().await;
                            done.changed()
                                .await
                                .assured("the client remains alive during repair");
                        }
                    };
                    nervix_primitives::time::timeout(Duration::from_secs(70), completed)
                        .await
                        .assured("the client completes before the server budget expires");
                    assert_bounded(&server);
                    server.shutdown(teardown_ceiling()).await;
                    assert_stopped(&server).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count
                        .checked_add(1)
                        .assured("only two fixture hosts finish");
                });
                result
            }
        });
        let client_finished = finished_tx.clone();
        let client_trace = event_trace.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut ready = ready_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client_seed = seed
                        .checked_add(1)
                        .assured("fixture seeds are below u64::MAX");
                    let client = bind("client", credentials, client_seed).await;
                    let peer =
                        ClusterNodeName::parse("server").assured("fixture node name is valid");
                    let live = BTreeSet::from([client.node_id().clone(), peer.clone()]);
                    client.replace_live_nodes(&live);
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    trace.record("client", format!("{fault:?} installed; peer registered"));
                    match fault {
                        NetworkFault::PartitionBeforeConnect
                        | NetworkFault::AsymmetricBeforeConnect => {
                            let setup_failed = async {
                                loop {
                                    nervix_primitives::task::consume_budget().await;
                                    let counters = client.snapshot().counters;
                                    let failures = counters.connection_failures
                                        [PoolClass::Management.index()]
                                        [ConnectionFailureReason::Setup.index()];
                                    if failures > 0 {
                                        break;
                                    }
                                    nervix_primitives::time::sleep(Duration::from_millis(10)).await;
                                }
                            };
                            nervix_primitives::time::timeout(HOST_DEADLINE, setup_failed)
                                .await
                                .assured("the partitioned dial reports a setup failure");
                            assert!(!client.is_connected_to(&peer));
                            assert_liveness_timeout(&client, &peer).await;
                            let disruption_deadline =
                                nervix_primitives::time::Instant::now() + Duration::from_secs(12);
                            nervix_primitives::time::sleep_until(disruption_deadline).await;
                            assert!(!client.is_connected_to(&peer));
                            assert_bounded(&client);
                            trace.record("client", "setup failed through prolonged partition");
                            fault.repair();
                            trace.record("client", "link repaired");
                        }
                        NetworkFault::HeldExchange
                        | NetworkFault::PartitionedExchange
                        | NetworkFault::AsymmetricEstablished => {
                            wait_for_connection(&client, &peer).await;
                            assert_liveness(&client, &peer).await;
                            let first = client
                                .request(&peer, BatchRequest { ipc: arrow_batch() })
                                .await
                                .assured("the first authenticated request succeeds");
                            assert_eq!(first.rows, 3);
                            trace.record("client", "authenticated exchange completed");
                            match fault {
                                NetworkFault::HeldExchange => turmoil::hold("client", "server"),
                                NetworkFault::PartitionedExchange => {
                                    turmoil::partition("client", "server")
                                }
                                NetworkFault::AsymmetricEstablished => {
                                    turmoil::partition_oneway("client", "server")
                                }
                                NetworkFault::PartitionBeforeConnect
                                | NetworkFault::AsymmetricBeforeConnect => {
                                    unreachable!("the initial-connect cases take the other arm")
                                }
                            }
                            let started = turmoil::elapsed();
                            assert_liveness_timeout(&client, &peer).await;
                            let request = BatchRequest { ipc: arrow_batch() };
                            let wait = Duration::from_secs(2);
                            let deadline = nervix_interconnect::ExchangeDeadline::Caller(
                                nervix_primitives::time::Instant::now() + wait,
                            );
                            let error = match client.request_by(&peer, request, deadline).await {
                                Ok(_) => {
                                    panic!("disrupted traffic must reach its caller's deadline")
                                }
                                Err(error) => error,
                            };
                            assert!(
                                matches!(
                                    error.current_context(),
                                    RequestError::DeadlinePassed {
                                        deadline: nervix_interconnect::ExchangeDeadlineKind::Caller,
                                        ..
                                    }
                                ),
                                "{error:?}"
                            );
                            assert!(
                                turmoil::elapsed()
                                    >= started + client.liveness().probe_timeout() + wait
                            );
                            assert_bounded(&client);
                            trace.record(
                                "client",
                                "request reached its caller's two-second deadline",
                            );
                            fault.repair();
                            trace.record("client", "link repaired");
                        }
                    }
                    wait_for_connection(&client, &peer).await;
                    wait_for_liveness_recovery(&client, &peer).await;
                    let response = client
                        .request(&peer, BatchRequest { ipc: arrow_batch() })
                        .await
                        .assured("the repaired authenticated peer answers again");
                    assert_eq!(response.rows, 3);
                    assert_eq!(response.peer, *client.node_id());
                    assert_bounded(&client);
                    trace.record("client", "authenticated exchange recovered");
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    assert_stopped(&client).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count
                        .checked_add(1)
                        .assured("only two fixture hosts finish");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(Duration::from_secs(80), async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("the fault scenario hosts finish within their simulated budget");
            Ok(())
        });
        fault.install(simulation);
    })
}

#[test]
fn network_disruption_respects_deadlines_and_repairs_authenticated_service() {
    for fault in [
        NetworkFault::PartitionBeforeConnect,
        NetworkFault::AsymmetricBeforeConnect,
        NetworkFault::HeldExchange,
        NetworkFault::PartitionedExchange,
        NetworkFault::AsymmetricEstablished,
    ] {
        let scenario = Scenario {
            name: fault.name(),
            fault_plan: fault.plan(),
            seeds: fault.seeds(),
        };
        scenario.check(fault_config, |run| exercise_fault(fault, run));
    }
}
