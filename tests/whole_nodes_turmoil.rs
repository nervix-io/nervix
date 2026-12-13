//! Whole Nervix nodes run under one seeded network and clock.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** Provisioning a simulated cluster and observing it through client sessions.
//! - **Depends on.** The complete server composition, native client, and the Turmoil scenario driver.
//! - **Must not know.** The internal representation of the stores the restarted node reopens.

#[path = "common/node_detection.rs"]
mod node_detection;
#[path = "../crates/interconnect/tests/simulation/runner.rs"]
mod runner;
#[path = "../crates/interconnect/tests/simulation/scenario.rs"]
mod scenario;

use std::{
    cell::Cell,
    collections::BTreeMap,
    fs, io,
    net::{Ipv4Addr, SocketAddr},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};

use arrow_array::{Int64Array, RecordBatch};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{
    Client, CommandOutcome, ConnectOptions, ExecutionHandle, ProducerOutcome,
};
use nervix_client_wire::{
    CellView, Leadership, StateInspectionPage, StateInspectionResult, StateInspectionUnit,
};
use nervix_dns::{DnsResolver, DnsSettings};
use nervix_interconnect::TransportEntropy;
use nervix_model_harness::turmoil;
use nervix_models::{
    ClientProducerLimits, ClusterNodeName, DomainName, NodeEndpoint, ParseAsType, SchemaField,
};
use nervix_primitives::{
    net::TcpStream,
    sync::{StdArc, mpsc, oneshot},
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::{sleep, system_time, timeout},
};
use nervix_server::{
    ConfiguredFaultInjection, SchedulerMode,
    application::{Application, NodeIdentity, NodeSettings, SimulationSeeds},
    capacity::{CapacitySettings, CpuDetection},
};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};
use runner::{
    HostSupervisor, NetworkParameters, SemanticTrace, SimulatedEntropy, SimulationBounds,
    SimulationConfig, SimulationError, Topology,
};
use scenario::{Scenario, ScenarioRun};
use ubyte::ByteUnit;

const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
const CLUSTER: &str = "whole-nodes";
const NODES: [&str; 3] = ["node-1", "node-2", "node-3"];
const DOMAIN: &str = "replay_domain";
const SESSION_PORT: u16 = 7441;
const INTERCONNECT_PORT: u16 = 7442;
const PASSWORD: &str = "turmoil-test";
const EVENT_KEY: i64 = 1;
const TICK: Duration = Duration::from_millis(10);
const POLL: Duration = Duration::from_millis(100);
const READY: Duration = Duration::from_secs(60);

#[test]
fn whole_nodes_run_the_graph_through_client_sessions() {
    Scenario {
        name: "whole nodes start and serve graph commands",
        fault_plan: "none; three Nervix nodes elect a leader, apply a graph and answer local \
                     status",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Start)
    });
}

#[test]
fn whole_nodes_replay_partition_restart_and_leader_loss_during_relocation() {
    Scenario {
        name: "whole nodes recover during a move",
        fault_plan: "partition a follower, restart it from its own stores, then crash the leader \
                     while it is preparing a relocation",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Disrupt)
    });
}

#[test]
fn whole_nodes_end_a_move_whose_leader_is_lost_before_its_switch() {
    Scenario {
        name: "a move whose leader is lost before its switch",
        fault_plan: "crash the leader while it holds the relocation of the deduplicator before \
                     the switch; the next leader ends the move and the resumed command moves it \
                     once",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Move(MoveFault::LeaderLostBeforeSwitch))
    });
}

#[test]
fn whole_nodes_finish_a_move_whose_leader_is_lost_after_its_switch() {
    Scenario {
        name: "a move whose leader is lost after its switch",
        fault_plan: "crash the leader once the relocation of the deduplicator switched and before \
                     the destination activates it; the next leader activates and ends the move",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Move(MoveFault::LeaderLostAfterSwitch))
    });
}

#[test]
fn whole_nodes_keep_the_copy_of_a_destination_restarted_before_the_switch() {
    Scenario {
        name: "a move whose destination restarts before its switch",
        fault_plan: "crash and restart the destination of the relocation after it confirmed its \
                     copy and before the switch, holding back its new run's record until the \
                     switch",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(
                run,
                Check::Move(MoveFault::DestinationRestartedBeforeSwitch),
            )
    });
}

#[test]
fn whole_nodes_complete_a_move_whose_source_is_cut_off_from_the_leader_while_it_prepares() {
    Scenario {
        name: "a move whose source is cut off from the leader while it prepares",
        fault_plan: "sever the link between the deduplicator's owner and the leader as the \
                     relocation starts, for less than the unavailability timeout, then mend it",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Move(MoveFault::SourceCutOffDuringPreparation))
    });
}

#[test]
fn whole_nodes_replicate_a_resource_after_source_loss_leader_change_and_rejoin() {
    Scenario {
        name: "resource replication follows availability and leadership",
        fault_plan: "cut the archive stream after its first chunk, repair it, then replace the \
                     leader while its fetched copy is being installed; restart the old leader",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Resources)
    });
}

#[test]
fn whole_nodes_join_after_resource_upload_fetches_the_committed_version() {
    Scenario {
        name: "a node joining after an upload fetches the committed version",
        fault_plan: "stop one follower, upload on the two live nodes, then restart that follower",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ResourceJoin)
    });
}

fn configuration(seed: u64) -> SimulationConfig {
    SimulationConfig {
        seed,
        epoch: UNIX_EPOCH + Duration::from_secs(1_800_000_000),
        topology: Topology::Ipv4,
        network: NetworkParameters::LOSSLESS,
        bounds: SimulationBounds {
            simulated_duration: Duration::from_secs(300),
            tick: TICK,
            max_steps: NonZeroUsize::new(30_000).assured("the total step budget is positive"),
            wall_duration: Duration::from_secs(45),
        },
    }
}

struct Fixture {
    root: tempfile::TempDir,
    authority: Certificate,
    key: KeyPair,
    ca: PathBuf,
    fault: ConfiguredFaultInjection,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Check {
    Start,
    Disrupt,
    Move(MoveFault),
    Resources,
    ResourceJoin,
}

/// Where a relocation of the deduplicator meets its fault.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MoveFault {
    LeaderLostBeforeSwitch,
    LeaderLostAfterSwitch,
    DestinationRestartedBeforeSwitch,
    SourceCutOffDuringPreparation,
}

enum Fault {
    Partition(&'static str),
    Repair(&'static str),
    Sever(&'static str, &'static str),
    Mend(&'static str, &'static str),
    Crash(&'static str),
    Restart(&'static str),
}

struct FaultRequest {
    fault: Fault,
    applied: oneshot::Sender<()>,
}

impl Fault {
    fn apply(self, simulation: &mut turmoil::Sim<'_>, handle: &ConfiguredFaultInjection) {
        match self {
            Self::Partition(node) => {
                for peer in NODES.into_iter().filter(|peer| *peer != node) {
                    simulation.partition(node, peer);
                }
            }
            Self::Repair(node) => {
                for peer in NODES.into_iter().filter(|peer| *peer != node) {
                    simulation.repair(node, peer);
                }
            }
            Self::Sever(node, peer) => simulation.partition(node, peer),
            Self::Mend(node, peer) => simulation.repair(node, peer),
            Self::Crash(node) => {
                handle.unregister_simulated_host(
                    &node.parse().assured("the fixture node name is valid"),
                );
                simulation.crash(node);
            }
            Self::Restart(node) => simulation.bounce(node),
        }
    }
}

impl Fixture {
    fn new() -> io::Result<Self> {
        let root = tempfile::tempdir()?;
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let authority = params.self_signed(&key).map_err(io::Error::other)?;
        let ca = root.path().join("ca.pem");
        fs::write(&ca, authority.pem())?;
        let fault = ConfiguredFaultInjection::default();
        fault.set_scheduler_mode(SchedulerMode::Sticky);
        Ok(Self {
            root,
            authority,
            key,
            ca,
            fault,
        })
    }

    fn run(self, run: ScenarioRun, check: Check) -> Result<(), SimulationError> {
        let seed = run.seed();
        let trace = run.trace();
        let nodes = NODES.map(|name| {
            self.provision(name)
                .assured("the fixture can provision its declared node")
        });
        let resource_dir = self.root.path().join("resource-fixture");
        if matches!(check, Check::Resources | Check::ResourceJoin) {
            fs::create_dir(&resource_dir).assured("the resource fixture directory is created");
            fs::write(resource_dir.join("content.bin"), vec![b'r'; 1024 * 1024])
                .assured("the resource fixture content is written");
        }
        let (faults, mut requested) = mpsc::channel(1);
        let controls = self.fault.clone();
        let pauses = self.fault.clone();
        let host_faults = self.fault;
        let _root = self.root;
        let setup = move |simulation: &mut turmoil::Sim<'_>| {
            for (name, identity) in NODES.into_iter().zip(nodes) {
                let stream = SimulatedEntropy::new(seed, name);
                let started = Cell::new(false);
                let fault = host_faults.clone();
                let host_trace = trace.clone();
                simulation.host(name, move || {
                    let identity = identity.clone();
                    let fault = fault.clone();
                    let trace = host_trace.clone();
                    let first_start = !started.replace(true);
                    let transport_seed = stream.next_u64();
                    let entropy = SimulatedEntropy::new(transport_seed, "interconnect");
                    let seeds = SimulationSeeds {
                        transport: TransportEntropy::from_source(move || entropy.next_u64()),
                        consensus: stream.next_u64(),
                        gossip: stream.next_u64(),
                    };
                    HostSupervisor::run(async move {
                        if first_start {
                            trace.record(name, "starting the node");
                        } else {
                            trace.record(name, "restarting the node with its own files");
                        }
                        Self::application(identity, fault, first_start, check)?
                            .run(seeds)
                            .await
                            .map_err(|report| io::Error::other(format!("{report:#}")))
                    })
                });
            }
            simulation.client("observer", async move {
                HostSupervisor::run(async move {
                    exercise(trace, check, faults, pauses, resource_dir).await
                })
                .await
            });
        };
        match check {
            Check::Start => run.simulate(setup),
            Check::Disrupt | Check::Move(_) | Check::Resources | Check::ResourceJoin => {
                run.simulate_with_control(setup, move |simulation| {
                    if let Ok(FaultRequest { fault, applied }) = requested.try_recv() {
                        fault.apply(simulation, &controls);
                        applied
                            .send(())
                            .assured("the observer waits for the controller to apply its fault");
                    }
                })
            }
        }
    }

    fn provision(&self, name: &str) -> io::Result<NodeIdentity> {
        let directory = self.root.path().join(name);
        fs::create_dir(&directory)?;
        let (certificate, key) = self.certificate(name, &directory)?;
        let bootstrap = name == NODES[0];
        Ok(NodeIdentity::builder()
            .cluster_id(CLUSTER.to_string())
            .node_id(name.parse().map_err(io::Error::other)?)
            .allow_bootstrap(bootstrap)
            .cluster_bootstrap_host(
                (!bootstrap).then(|| format!("{}:{INTERCONNECT_PORT}", NODES[0])),
            )
            .addr(listen(SESSION_PORT))
            .grpc_advertise_addr(NodeEndpoint::new(name, SESSION_PORT))
            .http_listen_addr(listen(7443))
            .https_listen_addr(listen(7444))
            .observability_listen_addr(listen(7445))
            .web_console_listen_addr(listen(7446))
            .web_console_advertise_addr(Some(NodeEndpoint::new(name, 7446)))
            .interconnect_listen_addr(listen(INTERCONNECT_PORT))
            .interconnect_advertise_addr(NodeEndpoint::new(name, INTERCONNECT_PORT))
            .interconnect_tls_ca(self.ca.clone())
            .interconnect_tls_cert(certificate)
            .interconnect_tls_key(key)
            .init_default_user_password(bootstrap.then(|| PASSWORD.to_string()))
            .db_path(directory.join("data"))
            .temp_dir(directory.join("tmp"))
            .build())
    }

    fn application(
        identity: NodeIdentity,
        fault: ConfiguredFaultInjection,
        first_start: bool,
        check: Check,
    ) -> io::Result<Application> {
        let mut settings = NodeSettings {
            capacity: CapacitySettings::resolve(Some(ByteUnit::Gibibyte(8)), Some(2), None)
                .map_err(|report| io::Error::other(report.into_error()))?,
            ..NodeSettings::default()
        };
        if identity.allow_bootstrap && first_start {
            settings.parameter_seeds.password_iterations = Some(1);
        }
        if check == Check::Resources {
            settings.operational.control_plane = nervix_models::ControlPlaneCapabilities::resolve(
                nervix_models::ControlPlaneCapabilityValues {
                    resource_replication_retry_interval: Some(Duration::from_secs(30)),
                    ..Default::default()
                },
            )
            .assured("the long retry interval is a valid node capability");
        }
        Ok(Application::builder()
            .identity(identity)
            .detection(node_detection::detection_double(&BTreeMap::new())?)
            .cpu_detection(CpuDetection::Resolved(NonZeroU64::new(2)))
            .fault_injection(fault)
            .settings(settings)
            .build())
    }

    fn certificate(&self, name: &str, directory: &Path) -> io::Result<(PathBuf, PathBuf)> {
        let mut params =
            CertificateParams::new(vec![name.to_string()]).map_err(io::Error::other)?;
        let identity = format!("nervix://cluster/{CLUSTER}/node/{name}");
        params
            .subject_alt_names
            .push(SanType::URI(identity.try_into().map_err(io::Error::other)?));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let certificate = params
            .signed_by(&key, &self.authority, &self.key)
            .map_err(io::Error::other)?;
        let certificate_path = directory.join("certificate.pem");
        let key_path = directory.join("key.pem");
        fs::write(&certificate_path, certificate.pem())?;
        fs::write(&key_path, key.serialize_pem())?;
        Ok((certificate_path, key_path))
    }
}

fn listen(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::UNSPECIFIED, port))
}

async fn exercise(
    trace: SemanticTrace,
    check: Check,
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    resource_dir: PathBuf,
) -> io::Result<()> {
    let first = ready(NODES[0]).await?;
    let second = ready(NODES[1]).await?;
    let third = ready(NODES[2]).await?;
    wait_for_voters(&first).await?;
    let leader = observe_leader(&first, None).await?;
    trace.record("observer", format!("three nodes ready, leader {leader}"));
    if check == Check::Resources {
        return resource_fault_plan(
            trace,
            [&first, &second, &third],
            faults,
            pauses,
            leader,
            resource_dir,
        )
        .await;
    }
    if check == Check::ResourceJoin {
        return resource_join_plan(trace, &first, faults, leader, resource_dir).await;
    }
    let initial_leader = host_name(&leader)?;
    command(&first, &format!("CORDON NODE {initial_leader};")).await?;
    command(&first, "CREATE UNPACED DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    command(&first, "BEGIN;").await?;
    command(&first, GRAPH).await?;
    command(&first, "COMMIT;").await?;
    command(&first, "START;").await?;
    command(&first, &format!("UNCORDON NODE {initial_leader};")).await?;
    publish(&first, EVENT_KEY).await?;
    let page = wait_for_state(&first, None).await?;
    let owner = page
        .units
        .first()
        .assured("the running deduplicator reports a unit")
        .owner
        .clone();
    trace.record(
        "observer",
        format!("record acknowledged, deduplicator owner {owner} has the key"),
    );
    let sessions = [&first, &second, &third];
    for (name, client) in NODES.into_iter().zip(sessions) {
        consume_budget().await;
        command(client, "SHOW CLUSTER STATUS;").await?;
        client.set_domain(Some(domain())).await;
        wait_for_state(client, Some(&owner)).await?;
        trace.record(
            "observer",
            format!("{name} served cluster status and graph state"),
        );
    }
    match check {
        Check::Start => {
            check_session_response_date(NODES[0]).await?;
            trace.record(
                "observer",
                "the session listener dated its response in simulated time",
            );
        }
        Check::Disrupt => fault_plan(trace, sessions, faults, pauses, leader, owner).await?,
        Check::Move(fault) => {
            let roles = MoveRoles::of(&leader, &owner)?;
            move_plan(trace, sessions, faults, pauses, roles, fault).await?;
        }
        Check::Resources => unreachable!("resource checks return before the graph setup"),
        Check::ResourceJoin => unreachable!("resource checks return before the graph setup"),
    }
    Ok(())
}

async fn check_session_response_date(node: &str) -> io::Result<()> {
    let resolver = DnsResolver::simulated(DnsSettings::default());
    let addresses = resolver
        .resolve(node, SESSION_PORT, READY)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let address = addresses
        .into_iter()
        .next()
        .assured("the registered simulated node has one address");
    let stream = TcpStream::connect(address).await?;
    let (sender, connection) = h2::client::handshake(stream)
        .await
        .map_err(io::Error::other)?;
    let _connection = AbortOnDropHandle::new(spawn(connection));
    let mut sender = sender.ready().await.map_err(io::Error::other)?;
    let request = http::Request::get(format!("http://{node}:{SESSION_PORT}/"))
        .body(())
        .map_err(io::Error::other)?;
    let before = system_time();
    let (response, _) = sender
        .send_request(request, true)
        .map_err(io::Error::other)?;
    let response = response.await.map_err(io::Error::other)?;
    let date = response
        .headers()
        .get(http::header::DATE)
        .ok_or_else(|| io::Error::other("the session listener returned no Date header"))?;
    let date = date.to_str().map_err(io::Error::other)?;
    let observed = httpdate::parse_http_date(date).map_err(io::Error::other)?;
    // HTTP dates have one-second resolution, so the response can name any second in the exchange.
    let predates_request = before
        .duration_since(observed)
        .is_ok_and(|age| age >= Duration::from_secs(1));
    if predates_request || observed > system_time() {
        return Err(io::Error::other(format!(
            "the session listener returned {date} outside simulated request time"
        )));
    }
    Ok(())
}

async fn resource_join_plan(
    trace: SemanticTrace,
    observer: &Client,
    faults: mpsc::Sender<FaultRequest>,
    leader: ClusterNodeName,
    resource_dir: PathBuf,
) -> io::Result<()> {
    let leader_name = host_name(&leader)?;
    let joiner = NODES
        .into_iter()
        .find(|name| *name != leader_name && *name != NODES[0])
        .assured("the leader and observer leave a follower to restart");
    request(&faults, Fault::Crash(joiner)).await?;
    wait_for_node_lost(observer, joiner).await?;

    command(observer, "CREATE DOMAIN replay_domain;").await?;
    observer.set_domain(Some(domain())).await;
    command(observer, "CREATE RESOURCE event_archive;").await?;
    let uploaded = timeout(
        READY,
        observer.upload_resource_from_directory("event_archive", resource_dir, |_| {}),
    )
    .await
    .map_err(|_| io::Error::other("the upload did not complete on the two live nodes"))?
    .map_err(|report| io::Error::other(report.into_error()))?;
    if !uploaded.succeeded() {
        return Err(io::Error::other(uploaded.message));
    }
    trace.record("observer", format!("uploaded while {joiner} was stopped"));

    request(&faults, Fault::Restart(joiner)).await?;
    let returned = ready(joiner).await?;
    returned.set_domain(Some(domain())).await;
    wait_for_voters(observer).await?;
    wait_for_resource_ready(&returned, joiner).await?;
    trace.record(
        "observer",
        format!("{joiner} joined and fetched the committed version"),
    );
    Ok(())
}

async fn resource_fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    resource_dir: PathBuf,
) -> io::Result<()> {
    let [first, second, third] = sessions;
    let leader_name = host_name(&leader)?;
    let destination = NODES
        .into_iter()
        .find(|name| *name != leader_name && *name != NODES[0])
        .assured("the leader and observer leave a follower to receive the resource");
    let destination_node: ClusterNodeName = destination
        .parse()
        .assured("the destination has a valid node name");
    let (_, destination_client) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == destination)
        .assured("the destination has a client session");
    let (_, survivor) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name != leader_name && *name != destination)
        .assured("a third node remains to elect the next leader");

    command(first, "CREATE DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    command(first, "CREATE RESOURCE event_archive;").await?;
    for client in [first, second, third] {
        client.set_domain(Some(domain())).await;
    }
    pauses.pause_resource_fetch_after_first_chunk_on(destination_node.clone());
    pauses.pause_resource_installation_on(destination_node.clone());
    let uploading = (*first).clone();
    let _upload = AbortOnDropHandle::new(spawn(async move {
        uploading
            .upload_resource_from_directory("event_archive", resource_dir, |_| {})
            .await
    }));
    timeout(
        READY,
        pauses.wait_for_resource_fetch_chunk_pause(&destination_node),
    )
    .await
    .map_err(|_| io::Error::other("the destination never fetched its first archive chunk"))?;

    request(&faults, Fault::Partition(destination)).await?;
    wait_for_node_lost(first, destination).await?;
    // A failed fetch from an apparently reachable source uses the declared retry. Wait until
    // this node has actually observed the source's loss, so repairing the partition supplies
    // the availability event that is supposed to wake it before that retry.
    for peer in NODES.into_iter().filter(|peer| *peer != destination) {
        wait_for_node_lost(destination_client, peer).await?;
    }
    trace.record(
        "observer",
        format!("{destination} observed its sources leave before the cut fetch ended"),
    );
    pauses.release_resource_fetch_chunk_pause(&destination_node);
    timeout(READY, async {
        loop {
            consume_budget().await;
            if pauses.resource_fetch_failures(&destination_node) > 0 {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the cut did not fail the in-flight archive fetch"))?;
    trace.record(
        "observer",
        format!("{destination}'s in-flight fetch failed"),
    );
    request(&faults, Fault::Repair(destination)).await?;
    wait_for_node_live(destination_client, leader_name).await?;
    trace.record(
        "observer",
        format!("{destination} sees its source available after repair"),
    );
    timeout(
        Duration::from_secs(5),
        pauses.wait_for_resource_installation_pause(&destination_node),
    )
    .await
    .map_err(|_| io::Error::other("the returning source did not beat the 30-second retry"))?;
    trace.record(
        "observer",
        format!("{destination} fetched after source repair and paused before publication"),
    );

    request(&faults, Fault::Crash(leader_name)).await?;
    pauses.release_resource_installation_pause(&destination_node);
    let new_leader = observe_leader(survivor, Some(&leader)).await?;
    wait_for_resource_ready(survivor, destination).await?;
    trace.record(
        "observer",
        format!("new leader {new_leader} committed {destination}'s ready copy"),
    );

    request(&faults, Fault::Restart(leader_name)).await?;
    let returned = ready(leader_name).await?;
    returned.set_domain(Some(domain())).await;
    wait_for_voters(survivor).await?;
    wait_for_resource_ready(&returned, leader_name).await?;
    trace.record(
        "observer",
        format!("{leader_name} rejoined after the upload and holds its ready copy"),
    );
    Ok(())
}

async fn wait_for_node_lost(client: &Client, node: &str) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW NODES;").await
                && let Some(inspection) = outcome.node_inspection
                && inspection
                    .nodes
                    .iter()
                    .any(|row| row.name.as_str() == node && !row.live)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{node}'s loss never became visible")))
}

async fn wait_for_node_live(client: &Client, node: &str) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW NODES;").await
                && let Some(inspection) = outcome.node_inspection
                && inspection
                    .nodes
                    .iter()
                    .any(|row| row.name.as_str() == node && row.live)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{node}'s return never became visible")))
}

async fn wait_for_resource_ready(client: &Client, node: &str) -> io::Result<()> {
    let expected = format!("- {node} topology=alive state=ready");
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "DESCRIBE RESOURCE event_archive VERSION 1;").await
                && outcome.message.contains(&expected)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{node} never reported its ready resource copy")))
}

async fn fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    owner: ClusterNodeName,
) -> io::Result<()> {
    let [observer, ..] = sessions;
    let coordinator = host_name(&leader)?;
    let source = host_name(&owner)?;
    if source == coordinator {
        return Err(io::Error::other(
            "the move needs a state owner that survives the leader crash",
        ));
    }
    let destination = NODES
        .into_iter()
        .find(|name| *name != coordinator && *name != source)
        .assured("the leader and state owner leave a third node to receive the state");
    let (_, survivor) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == source)
        .assured("the fixture opened one client session on the source host");
    request(&faults, Fault::Partition(destination)).await?;
    trace.record(
        "observer",
        format!("partitioned {destination} from its two peers"),
    );
    command(
        observer,
        "CREATE SCHEMA created_with_one_peer_isolated ( id I64 );",
    )
    .await?;
    request(&faults, Fault::Repair(destination)).await?;
    request(&faults, Fault::Crash(destination)).await?;
    let origin = format!("http://{destination}:{SESSION_PORT}");
    let options = ConnectOptions::default().with_basic_auth("default", PASSWORD);
    assert!(
        Client::connect_with_options(origin, None, options)
            .await
            .is_err()
    );
    request(&faults, Fault::Restart(destination)).await?;
    let returned = ready(destination).await?;
    returned.set_domain(Some(domain())).await;
    wait_for_state(&returned, Some(&owner)).await?;
    wait_for_voters(observer).await?;
    trace.record(
        "observer",
        format!("{destination} reopened its stores and served the graph"),
    );

    let coordinator_client = ready(coordinator).await?;
    coordinator_client.set_domain(Some(domain())).await;
    let relocation =
        format!("RELOCATE DEDUPLICATOR dedupe ONTO NODE {destination} IGNORE PREFERENCES;");
    let relocation = coordinator_client.prepare_execution(relocation).await;
    let original_attempt = relocation.clone();
    let domain = domain();
    pauses.pause_ownership_handoff_commit(domain.clone());
    let moving = AbortOnDropHandle::new(spawn(async move {
        coordinator_client.execute_prepared(&original_attempt).await
    }));
    timeout(
        READY,
        pauses.wait_for_ownership_handoff_commit_pause(&domain),
    )
    .await
    .map_err(|_| io::Error::other("relocation never reached the commit pause"))?;
    trace.record(
        "observer",
        format!("moving the deduplicator from {source} to {destination}"),
    );
    request(&faults, Fault::Crash(coordinator)).await?;
    trace.record("observer", format!("crashed leader {coordinator}"));
    // The observer abandons the failed connection and keeps the admitted command's identity.
    moving.abort();
    match moving.await {
        Ok(Ok(outcome)) if outcome.succeeded() => {
            return Err(io::Error::other(
                "the move completed before its paused commit",
            ));
        }
        Err(error) if !error.is_cancelled() => return Err(io::Error::other(error)),
        Ok(_) | Err(_) => {}
    }
    pauses.release_ownership_handoff_commit_pause(&domain);
    let elected = observe_leader(survivor, Some(&leader)).await?;
    trace.record(
        "observer",
        format!("leader {coordinator} crashed during the move, elected {elected}"),
    );
    let outcome = timeout(READY, survivor.execute_prepared(&relocation))
        .await
        .map_err(|_| io::Error::other("the surviving nodes never answered the admitted move"))?
        .map_err(|report| io::Error::other(report.into_error()))?;
    if !outcome.succeeded() {
        return Err(io::Error::other(format!(
            "the admitted move failed on the surviving nodes: {}",
            outcome.message
        )));
    }
    trace.record("observer", "the surviving nodes answered the admitted move");
    let destination = destination
        .parse()
        .assured("the destination is a valid node name");
    wait_for_state(survivor, Some(&destination)).await?;
    trace.record(
        "observer",
        format!("deduplicator on {destination} kept its key after the move"),
    );
    Ok(())
}

/// The nodes a relocation of the deduplicator involves: the leader that runs it, the deduplicator's
/// owner and the third node it moves to.
struct MoveRoles {
    coordinator: &'static str,
    source: &'static str,
    destination: &'static str,
}

impl MoveRoles {
    fn of(leader: &ClusterNodeName, owner: &ClusterNodeName) -> io::Result<Self> {
        let coordinator = host_name(leader)?;
        let source = host_name(owner)?;
        if source == coordinator {
            return Err(io::Error::other(
                "the move needs a state owner other than the leader",
            ));
        }
        let destination = NODES
            .into_iter()
            .find(|name| *name != coordinator && *name != source)
            .assured("the leader and the state owner leave a third node to receive the state");
        Ok(Self {
            coordinator,
            source,
            destination,
        })
    }

    fn destination_node(&self) -> ClusterNodeName {
        self.destination
            .parse()
            .assured("the destination is a valid node name")
    }
}

/// How long the link between the deduplicator's owner and the leader stays severed: well under the
/// cluster's unavailability timeout, so the cut costs the move time and loses no node.
const SEVERED: Duration = Duration::from_secs(2);

/// Relocates the deduplicator from its owner to the third node while `fault` strikes, and checks
/// through the client interface that the move is recorded beside the unit, that its command answers
/// once with the move it made, that the move ends, that the deduplicator holds its key on its new
/// node before anything else arrives, and that admission is open again.
async fn move_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    roles: MoveRoles,
    fault: MoveFault,
) -> io::Result<()> {
    let (_, survivor) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == roles.source)
        .assured("the fixture opened one client session on the source host");
    let coordinator = ready(roles.coordinator).await?;
    coordinator.set_domain(Some(domain())).await;
    let relocation = coordinator
        .prepare_execution(format!(
            "RELOCATE DEDUPLICATOR dedupe ONTO NODE {} IGNORE PREFERENCES;",
            roles.destination
        ))
        .await;
    let attempt = relocation.clone();
    let domain = domain();
    let answer = match fault {
        MoveFault::LeaderLostBeforeSwitch => {
            pauses.pause_ownership_handoff_commit(domain.clone());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_commit_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its switch"))?;
            expect_move_line(survivor, roles.source, "preparing").await?;
            trace.record(
                "observer",
                format!("the move to {} is recorded preparing", roles.destination),
            );
            request(&faults, Fault::Crash(roles.coordinator)).await?;
            abandon(moving).await?;
            pauses.release_ownership_handoff_commit_pause(&domain);
            resume(&trace, survivor, &relocation, roles.coordinator).await?
        }
        MoveFault::LeaderLostAfterSwitch => {
            pauses.pause_ownership_handoff_activation(domain.clone());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_activation_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its activation"))?;
            expect_move_line(survivor, roles.destination, "switched").await?;
            trace.record(
                "observer",
                format!("the move to {} is recorded switched", roles.destination),
            );
            request(&faults, Fault::Crash(roles.coordinator)).await?;
            abandon(moving).await?;
            pauses.release_ownership_handoff_activation_pause(&domain);
            resume(&trace, survivor, &relocation, roles.coordinator).await?
        }
        MoveFault::DestinationRestartedBeforeSwitch => {
            pauses.pause_ownership_handoff_commit(domain.clone());
            pauses.hold_node_record_announcement(roles.destination_node());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_commit_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its switch"))?;
            request(&faults, Fault::Crash(roles.destination)).await?;
            request(&faults, Fault::Restart(roles.destination)).await?;
            trace.record(
                "observer",
                format!(
                    "{} restarted after it confirmed its copy",
                    roles.destination
                ),
            );
            pauses.release_ownership_handoff_commit_pause(&domain);
            wait_for_dedupe_line(survivor, |line| {
                line.contains(&format!("owner={}", roles.destination))
            })
            .await?;
            trace.record(
                "observer",
                format!("the move switched to the restarted {}", roles.destination),
            );
            pauses.release_node_record_announcement(&roles.destination_node());
            settle(moving).await?
        }
        MoveFault::SourceCutOffDuringPreparation => {
            request(&faults, Fault::Sever(roles.source, roles.coordinator)).await?;
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            sleep(SEVERED).await;
            request(&faults, Fault::Mend(roles.source, roles.coordinator)).await?;
            trace.record(
                "observer",
                format!(
                    "{} and leader {} were cut off while the move prepared",
                    roles.source, roles.coordinator
                ),
            );
            settle(moving).await?
        }
    };
    let moved = format!(
        "relocated 1 of 1 execution unit(s) onto node '{}'",
        roles.destination
    );
    if !answer.succeeded() || !answer.message.contains(&moved) {
        return Err(io::Error::other(format!(
            "the relocation did not answer with the move it made: {}",
            answer.message
        )));
    }
    trace.record(
        "observer",
        "the relocation answered once with the move it made",
    );
    wait_for_dedupe_line(survivor, |line| !line.contains("move=")).await?;
    wait_for_state(survivor, Some(&roles.destination_node())).await?;
    trace.record(
        "observer",
        format!(
            "the move ended and the deduplicator kept its key on {}",
            roles.destination
        ),
    );
    publish(survivor, EVENT_KEY).await?;
    trace.record("observer", "admission is open again after the move");
    Ok(())
}

/// Waits for a leader other than `lost`, then executes the admitted relocation again through
/// `survivor` with its original identity, and answers what it answered.
async fn resume(
    trace: &SemanticTrace,
    survivor: &Client,
    relocation: &ExecutionHandle,
    lost: &str,
) -> io::Result<CommandOutcome> {
    let lost_node = lost.parse().assured("the lost leader is a valid node name");
    let elected = observe_leader(survivor, Some(&lost_node)).await?;
    trace.record(
        "observer",
        format!("leader {lost} crashed during the move, elected {elected}"),
    );
    timeout(READY, survivor.execute_prepared(relocation))
        .await
        .map_err(|_| io::Error::other("the surviving nodes never answered the admitted move"))?
        .map_err(|report| io::Error::other(report.into_error()))
}

/// Abandons an attempt that ran through a leader which crashed: the connection failed, and only the
/// admitted command's identity is kept.
async fn abandon<E>(moving: AbortOnDropHandle<Result<CommandOutcome, E>>) -> io::Result<()> {
    moving.abort();
    match moving.await {
        Ok(Ok(outcome)) if outcome.succeeded() => Err(io::Error::other(
            "the move completed before the step it was held at",
        )),
        Err(error) if !error.is_cancelled() => Err(io::Error::other(error)),
        Ok(_) | Err(_) => Ok(()),
    }
}

/// Waits for an attempt whose node survived, within the observer's bound, and answers its outcome.
async fn settle<E: std::error::Error + Send + Sync + 'static>(
    moving: AbortOnDropHandle<Result<CommandOutcome, error_stack::Report<E>>>,
) -> io::Result<CommandOutcome> {
    timeout(READY, moving)
        .await
        .map_err(|_| io::Error::other("the relocation never answered"))?
        .map_err(io::Error::other)?
        .map_err(|report| io::Error::other(report.into_error()))
}

/// Waits until the status `client` serves shows the deduplicator on `owner`, taking part in a
/// planned move in `phase`.
async fn expect_move_line(client: &Client, owner: &str, phase: &str) -> io::Result<()> {
    let wanted = [
        format!("owner={owner}"),
        "move_kind=planned".to_string(),
        format!("move_phase={phase}"),
    ];
    wait_for_dedupe_line(client, |line| {
        wanted.iter().all(|part| line.contains(part.as_str()))
    })
    .await
}

/// Waits until the deduplicator's line in the status `client` serves satisfies `wanted`.
async fn wait_for_dedupe_line(client: &Client, wanted: impl Fn(&str) -> bool) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW CLUSTER STATUS;").await
                && let Some(line) = outcome
                    .message
                    .lines()
                    .find(|line| line.contains("kind=deduplicator name=dedupe"))
                && wanted(line)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the deduplicator's status line never showed the move's state"))
}

async fn request(faults: &mpsc::Sender<FaultRequest>, fault: Fault) -> io::Result<()> {
    let (applied, acknowledgement) = oneshot::channel();
    faults
        .send(FaultRequest { fault, applied })
        .await
        .map_err(|_| io::Error::other("the fault controller ended"))?;
    acknowledgement.await.map_err(io::Error::other)
}

fn host_name(node: &ClusterNodeName) -> io::Result<&'static str> {
    NODES
        .into_iter()
        .find(|name| *name == node.as_str())
        .ok_or_else(|| io::Error::other(format!("unexpected cluster member {node}")))
}

async fn publish(client: &Client, key: i64) -> io::Result<()> {
    let limits = ClientProducerLimits {
        batches: NonZeroU32::MIN,
        bytes: NonZeroU64::new(65_536).assured("the test permits one small Arrow batch"),
    };
    let fields = vec![SchemaField {
        name: "event_id"
            .parse()
            .assured("the fixture column name is valid"),
        ty: ParseAsType::I64,
        optional: false,
        sensitive: false,
    }];
    let name = "ingest"
        .parse()
        .assured("the fixture ingestor name is valid");
    let producer = client
        .open_ingestor(domain(), name, fields, limits)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let array = StdArc::new(Int64Array::from(vec![key]));
    let batch = RecordBatch::try_new(StdArc::new(producer.arrow_schema()), vec![array])
        .map_err(io::Error::other)?;
    let batch = producer
        .batch(&batch)
        .map_err(|report| io::Error::other(report.into_error()))?;
    let outcome = producer
        .send(batch)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    if outcome != ProducerOutcome::Completed {
        return Err(io::Error::other(format!(
            "the producer did not confirm the batch: {outcome:?}"
        )));
    }
    Ok(())
}

async fn wait_for_state(
    client: &Client,
    owner: Option<&ClusterNodeName>,
) -> io::Result<StateInspectionPage> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW DEDUPLICATOR dedupe STATE;").await
                && let Some(state) = outcome.state
                && let StateInspectionResult::Page(page) = state.result
                && page.counts.rows == 1
                && let Some(unit) = page.units.first()
                && contains_key(unit)
            {
                match owner {
                    None => return page,
                    Some(expected) if expected == &unit.owner => return page,
                    Some(_) => {}
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "the deduplicator did not report its key on owner {owner:?}"
        ))
    })
}

fn contains_key(unit: &StateInspectionUnit) -> bool {
    for section in &unit.sections {
        for frame in &section.frames {
            if frame
                .batch()
                .rows()
                .any(|row| row.get(0) == Some(CellView::I64(EVENT_KEY)))
            {
                return true;
            }
        }
    }
    false
}

const GRAPH: &str = "
    CREATE SCHEMA event ( event_id I64 );
    CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
    CREATE RELAY deduped SCHEMA event UNPARAMETRIZED;
    CREATE CLIENT PRODUCER INGESTOR ingest FROM SCHEMA event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW TO inbound INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR dedupe FROM inbound
        DEDUPLICATE ON input.event_id MAX TIME 10m UNPARAMETRIZED
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
";

fn domain() -> DomainName {
    DOMAIN.parse().assured("the test domain name is valid")
}

async fn ready(name: &str) -> io::Result<Client> {
    let origin = format!("http://{name}:{SESSION_PORT}");
    timeout(READY, async {
        loop {
            consume_budget().await;
            let options = ConnectOptions::default().with_basic_auth("default", PASSWORD);
            if let Ok(client) = Client::connect_with_options(&origin, None, options).await
                && command(&client, "SHOW CLUSTER STATUS;").await.is_ok()
            {
                return client;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{name} never served cluster status")))
}

async fn wait_for_voters(client: &Client) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW NODES;").await
                && let Some(inspection) = outcome.node_inspection
                && NODES.into_iter().all(|name| {
                    inspection
                        .nodes
                        .iter()
                        .any(|row| row.name.as_str() == name && row.live && row.voter)
                })
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the three simulated hosts never became live voters"))
}

async fn observe_leader(
    client: &Client,
    excluding: Option<&ClusterNodeName>,
) -> io::Result<ClusterNodeName> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            let observed = match client.leadership() {
                Some(Leadership::ServingNode(node)) => Some(node),
                Some(Leadership::Remote(endpoints)) => Some(endpoints.node),
                Some(Leadership::Unknown) | None => None,
            };
            if let Some(node) = observed
                && excluding != Some(&node)
            {
                return node;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the session never observed an elected leader"))
}

async fn command(client: &Client, query: &str) -> io::Result<CommandOutcome> {
    let outcome = client
        .execute(query)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    if !outcome.succeeded() {
        return Err(io::Error::other(format!(
            "'{}': {}",
            query.trim(),
            outcome.message
        )));
    }
    Ok(outcome)
}
