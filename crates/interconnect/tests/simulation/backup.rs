//! Backup capture and section transfer over the authenticated simulated transport.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** Bounded multi-section capture and install assertions for materialized relay columns
//!   and window input and argument groups across a partition, sender identity mismatch, and
//!   receiving-process restart.
//! - **Depends on.** The transport fixture and production backup wire requests.
//! - **Must not know.** Persistent state stores or an actual server graph.

use error_stack::Report;
use futures_util::{StreamExt as _, stream};
use nervix_execution::ChargedBytes;
use nervix_interconnect::{
    StreamHandlerError, StreamingResponse,
    backup::{
        BeginRestoredStateUpload, CaptureDomainStateRequest, CaptureInventoryRequest,
        CapturePurpose, CapturedSectionInventory, CapturedStateSectionKind, DomainStateCapture,
        FetchCapturedSection, InstallRestoredStateAction, InstallRestoredStateRequest,
        RestoreStateInventory,
    },
};
use nervix_models::{
    CommandExecutionReference, CoordinationIdentity, RemoteRuntimeField, RemoteRuntimeValue,
    RestoreStateAuthority,
};
use nervix_primitives::sync::blocking::Mutex;

use super::*;

const SECTION_COUNT: usize = 6;
const SECTION_BYTES: usize = 6 * 1024 * 1024;
const CHUNK_BYTES: usize = 64 * 1024;
const CONTAINER_BYTES: usize = SECTION_COUNT * SECTION_BYTES;
// A 36 MiB fetch and 64 KiB-at-a-time install follow two intentional request deadlines.
// Leave room for every chunk at the fixture's 100 ms maximum network latency.
const TRANSFER_DEADLINE: Duration = Duration::from_secs(300);

/// How many established bulk connections of `transport` have ended so far.
fn closed_bulk_connections(transport: &Transport) -> u64 {
    transport.snapshot().counters.connection_failures[PoolClass::Bulk.index()]
        [ConnectionFailureReason::Closed.index()]
}

/// Wait, within one liveness probe's timeout, until a bulk connection of `transport` has ended
/// since it counted `closed_before`: an opening that failed only because its connection was gone.
async fn wait_for_closed_bulk_connection(transport: &Transport, closed_before: u64) {
    let closed = nervix_primitives::time::timeout(transport.liveness().probe_timeout(), async {
        while closed_bulk_connections(transport) == closed_before {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "a repaired fetch failed while its bulk connection stayed open: {:?}",
        transport.snapshot()
    );
}

fn backup_transfer_config(seed: u64) -> SimulationConfig {
    let mut config = fault_config(seed);
    config.bounds.simulated_duration = Duration::from_secs(320);
    config.bounds.max_steps =
        NonZeroUsize::new(400_000).assured("the large transfer step bound is nonzero");
    config
}

/// The captured sections a transfer stages: a materialized relay's column groups, or a window
/// branch's row-aligned input and argument groups, two sections per group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SectionSet {
    Materialized,
    Window,
}

impl SectionSet {
    /// The fixture window branch's key fingerprint.
    const WINDOW_BRANCH: [u8; 32] = [5; 32];

    fn path(self, index: usize) -> String {
        match self {
            Self::Materialized => format!(
                "domains/simulated/state/materialized_relay/state/groups/{index:010}/columns.arrow"
            ),
            Self::Window => {
                let group = index / 2;
                let file = if index.is_multiple_of(2) {
                    "input"
                } else {
                    "arguments"
                };
                let mut branch = String::with_capacity(64);
                for byte in Self::WINDOW_BRANCH {
                    branch.push_str(&format!("{byte:02x}"));
                }
                format!(
                    "domains/simulated/state/window_processor/latency/{branch}/groups/{group:010}/\
                     {file}.arrow"
                )
            }
        }
    }

    fn kind(self, index: usize) -> CapturedStateSectionKind {
        match self {
            Self::Materialized => CapturedStateSectionKind::MaterializedColumns,
            Self::Window if index.is_multiple_of(2) => CapturedStateSectionKind::WindowInputRows,
            Self::Window => CapturedStateSectionKind::WindowArgumentColumns,
        }
    }

    /// The upload of the native checkpoint the restore installs from the transferred sections.
    fn upload(self, coordination: &CoordinationIdentity) -> BeginRestoredStateUpload {
        let (placement, branch_fingerprint) = match self {
            Self::Materialized => (
                StatePlacementEnvelope {
                    domain: domain(),
                    state: RuntimeState::MaterializedRelay {
                        schema: SchemaFingerprint::from_digest([11; 32]).materialized_at(37),
                    },
                    kind: ModelKind::Relay,
                    identifier: ModelName::parse("state").assured("fixture relay is valid"),
                    unit: nervix_models::Unit::SINGLE,
                    branch_key: nervix_models::RemoteBranchKey::Unparametrized,
                },
                None,
            ),
            Self::Window => (
                StatePlacementEnvelope {
                    domain: domain(),
                    state: RuntimeState::WindowProcessor {
                        schema: SchemaFingerprint::from_digest([12; 32]),
                    },
                    kind: ModelKind::WindowProcessor,
                    identifier: ModelName::parse("latency").assured("fixture window is valid"),
                    unit: nervix_models::Unit::SINGLE,
                    branch_key: nervix_models::RemoteBranchKey::Direct(Box::new([
                        RemoteRuntimeField {
                            name: "tenant".to_string(),
                            value: RemoteRuntimeValue::String("acme".to_string()),
                        },
                    ])),
                },
                Some(Self::WINDOW_BRANCH),
            ),
        };
        BeginRestoredStateUpload {
            coordination: coordination.clone(),
            domain: domain(),
            authority: install_authority(),
            placement,
            branch_fingerprint,
            revision: 80,
            length: u64::try_from(CONTAINER_BYTES).assured("fixture length fits"),
            digest: container_digest(),
        }
    }
}

fn section_byte(index: usize) -> u8 {
    u8::try_from(index + 7).assured("the fixture has six sections")
}

fn container_digest() -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    for index in 0..SECTION_COUNT {
        let chunk = [section_byte(index); CHUNK_BYTES];
        for _ in 0..SECTION_BYTES / CHUNK_BYTES {
            hash.update(&chunk);
        }
    }
    *hash.finalize().as_bytes()
}

fn section_digest(index: usize) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    for _ in 0..SECTION_BYTES / CHUNK_BYTES {
        hash.update(&[section_byte(index); CHUNK_BYTES]);
    }
    *hash.finalize().as_bytes()
}

fn install_authority() -> RestoreStateAuthority {
    RestoreStateAuthority {
        leader: ClusterNodeName::parse("client").assured("fixture node is valid"),
        term: 1,
        execution: CommandExecutionReference::parse("restore-materialized")
            .assured("fixture execution is valid"),
        mutation_revision: 13,
        generation: 37,
    }
}

fn install_request(
    coordination: CoordinationIdentity,
    action: InstallRestoredStateAction,
) -> InstallRestoredStateRequest {
    InstallRestoredStateRequest {
        coordination,
        domain: domain(),
        authority: install_authority(),
        action,
    }
}

struct InstallReceiver {
    sections: SectionSet,
    incoming: Option<(u64, blake3::Hasher)>,
    finished: bool,
    published: bool,
}

impl InstallReceiver {
    fn new(sections: SectionSet) -> Self {
        Self {
            sections,
            incoming: None,
            finished: false,
            published: false,
        }
    }

    fn begin(&mut self, upload: BeginRestoredStateUpload) {
        assert_eq!(upload, self.sections.upload(&upload.coordination));
        self.incoming = Some((0, blake3::Hasher::new()));
        self.finished = false;
    }

    fn apply(&mut self, action: InstallRestoredStateAction) -> Result<(), RemoteOperationFailure> {
        let reject = || RemoteOperationFailure::rejected(RemoteOperationSubject::domain(&domain()));
        match action {
            InstallRestoredStateAction::Chunk { offset, payload } => {
                let (received, hash) = self.incoming.as_mut().ok_or_else(reject)?;
                assert_eq!(offset, *received);
                assert!(payload.len() <= CHUNK_BYTES);
                *received += u64::try_from(payload.len()).assured("bounded chunk fits");
                assert!(*received <= u64::try_from(CONTAINER_BYTES).assured("fixture length fits"));
                hash.update(&payload);
            }
            InstallRestoredStateAction::Finish => {
                let (received, hash) = self.incoming.take().ok_or_else(reject)?;
                assert_eq!(
                    received,
                    u64::try_from(CONTAINER_BYTES).assured("fixture length fits")
                );
                assert_eq!(hash.finalize().as_bytes(), &container_digest());
                self.finished = true;
            }
            InstallRestoredStateAction::Publish { inventory } => {
                if !self.finished {
                    return Err(reject());
                }
                assert_eq!(inventory.checkpoints, 1);
                assert_eq!(
                    inventory.payload_bytes,
                    u64::try_from(CONTAINER_BYTES).assured("fixture length fits")
                );
                self.published = true;
            }
        }
        Ok(())
    }
}

fn register_install_receiver(
    server: &Transport,
    sections: SectionSet,
) -> StdArc<Mutex<InstallReceiver>> {
    let receiver = StdArc::new(Mutex::new(InstallReceiver::new(sections)));
    let upload_receiver = receiver.clone();
    server
        .register_handler::<BeginRestoredStateUpload, _, _>(move |_, request| {
            let receiver = upload_receiver.clone();
            async move {
                receiver.lock().begin(request);
                Ok(())
            }
        })
        .assured("the upload receiver registers");
    let handler_receiver = receiver.clone();
    server
        .register_handler::<InstallRestoredStateRequest, _, _>(move |_, request| {
            let receiver = handler_receiver.clone();
            async move { receiver.lock().apply(request.action) }
        })
        .assured("the install receiver registers");
    receiver
}

async fn begin_install(
    client: &Transport,
    peer: &ClusterNodeName,
    coordination: &CoordinationIdentity,
    sections: SectionSet,
) {
    client
        .request(peer, sections.upload(coordination))
        .await
        .assured("the upload's opening arrives")
        .assured("the receiver has room for the upload");
}

async fn install_action(
    client: &Transport,
    peer: &ClusterNodeName,
    coordination: &CoordinationIdentity,
    action: InstallRestoredStateAction,
) {
    client
        .request(peer, install_request(coordination.clone(), action))
        .await
        .assured("bounded install request arrives")
        .assured("bounded install action succeeds");
}

async fn publish_install(
    client: &Transport,
    peer: &ClusterNodeName,
    coordination: &CoordinationIdentity,
) {
    install_action(
        client,
        peer,
        coordination,
        InstallRestoredStateAction::Finish,
    )
    .await;
    install_action(
        client,
        peer,
        coordination,
        InstallRestoredStateAction::Publish {
            inventory: RestoreStateInventory {
                checkpoints: 1,
                payload_bytes: u64::try_from(CONTAINER_BYTES).assured("fixture length fits"),
            },
        },
    )
    .await;
}

fn domain() -> DomainName {
    DomainName::parse("simulated").assured("fixture domain is valid")
}

fn fetch(sections: SectionSet, coordination: CoordinationIdentity) -> FetchCapturedSection {
    FetchCapturedSection {
        coordination,
        domain: domain(),
        path: sections.path(0),
    }
}

#[test]
fn backup_section_fetch_is_fenced_and_recovers_after_partition() {
    Scenario {
        name: "backup section transfer",
        fault_plan: "reject forged identities and bound stalled and partitioned fetches, then \
                     install six streamed sections totaling 36 MiB after repairing the link",
        seeds: &[101, 1000],
    }
    .check(backup_transfer_config, |run| {
        exercise_backup_section(run, SectionSet::Materialized)
    });
}

#[test]
fn window_sections_larger_than_the_bulk_budget_stream_across_a_partition() {
    Scenario {
        name: "window section transfer",
        fault_plan: "reject forged identities and bound stalled and partitioned fetches, then \
                     stream three window groups of input rows and argument columns totaling 36 \
                     MiB and install their window checkpoint after repairing the link",
        seeds: &[103],
    }
    .check(backup_transfer_config, |run| {
        exercise_backup_section(run, SectionSet::Window)
    });
}

#[test]
fn backup_inventory_is_bounded_across_a_partition_and_a_held_link() {
    Scenario {
        name: "backup inventory faults",
        fault_plan: "partition the link, then hold it, while the coordinator asks the capture \
                     owner for its staged section inventory; each request fails at the backup's \
                     ceiling and the repaired or released link lists the complete unchanged stage",
        seeds: &[104],
    }
    .check(fault_config, exercise_backup_inventory_faults);
}

/// The capture owner's staged sections, as an inventory request lists them.
fn staged_inventory(staged: &BTreeSet<usize>) -> Vec<CapturedSectionInventory> {
    staged
        .iter()
        .map(|index| CapturedSectionInventory {
            path: SectionSet::Materialized.path(*index),
            length: u64::try_from(SECTION_BYTES).assured("fixture length fits"),
            digest: section_digest(*index),
            kind: SectionSet::Materialized.kind(*index),
        })
        .collect()
}

/// The ceiling a backup gives its inventory requests in this fixture, as a backup's cut deadline
/// bounds them.
const INVENTORY_CEILING: Duration = Duration::from_secs(5);

/// Requires the coordinator's inventory request over a disrupted link to fail at the backup's own
/// ceiling rather than return or wait longer.
async fn assert_inventory_deadline(
    client: &Transport,
    peer: &ClusterNodeName,
    coordination: &CoordinationIdentity,
) {
    let started = turmoil::elapsed();
    let error = match client
        .request_by(
            peer,
            CaptureInventoryRequest {
                coordination: coordination.clone(),
                domain: domain(),
            },
            nervix_interconnect::ExchangeDeadline::OperationCeiling(
                nervix_primitives::time::Instant::now() + INVENTORY_CEILING,
            ),
        )
        .await
    {
        Ok(_) => panic!("an inventory request over a disrupted link must reach its ceiling"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.current_context(),
            RequestError::DeadlinePassed {
                deadline: nervix_interconnect::ExchangeDeadlineKind::OperationCeiling,
                ..
            }
        ),
        "{error:?}"
    );
    assert!(turmoil::elapsed() >= started + INVENTORY_CEILING);
}

/// Requires the capture owner to list exactly the complete stage its capture produced.
async fn assert_complete_inventory(
    client: &Transport,
    peer: &ClusterNodeName,
    coordination: &CoordinationIdentity,
) {
    let inventory = client
        .request(
            peer,
            CaptureInventoryRequest {
                coordination: coordination.clone(),
                domain: domain(),
            },
        )
        .await
        .assured("the restored link carries the inventory request")
        .assured("the fixture inventory succeeds");
    assert_eq!(
        inventory,
        staged_inventory(&(0..SECTION_COUNT).collect()),
        "a disrupted inventory request must leave the staged sections complete and unchanged"
    );
}

fn exercise_backup_inventory_faults(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    let server_trace = run.trace();
    let client_trace = run.trace();
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    let staged = StdArc::new(Mutex::new(BTreeSet::<usize>::new()));
                    let captures = StdArc::new(Mutex::new(0_usize));
                    let capture_stage = staged.clone();
                    let capture_count = captures.clone();
                    server
                        .register_handler::<CaptureDomainStateRequest, _, _>(move |_, _| {
                            let staged = capture_stage.clone();
                            let captures = capture_count.clone();
                            async move {
                                *staged.lock() = (0..SECTION_COUNT).collect();
                                *captures.lock() += 1;
                                Ok(DomainStateCapture::Staged)
                            }
                        })
                        .assured("capture handler registers");
                    let inventory_stage = staged.clone();
                    server
                        .register_handler::<CaptureInventoryRequest, _, _>(move |_, _| {
                            let staged = inventory_stage.clone();
                            async move { Ok(staged_inventory(&staged.lock())) }
                        })
                        .assured("inventory handler registers");
                    server
                        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
                            LivenessResponse {
                                peer: context.peer_node_id().clone(),
                            }
                        })
                        .assured("liveness handler registers");
                    server.replace_live_nodes(&BTreeSet::from([
                        server.node_id().clone(),
                        ClusterNodeName::parse("client").assured("fixture node is valid"),
                    ]));
                    ready.send_replace(true);
                    if !*done.borrow() {
                        nervix_primitives::time::timeout(TRANSFER_DEADLINE, done.changed())
                            .await
                            .assured("the disrupted inventories finish within their deadline")
                            .assured("the fixture client remains alive");
                    }
                    assert_eq!(
                        *staged.lock(),
                        (0..SECTION_COUNT).collect::<BTreeSet<_>>(),
                        "inventory requests never consume or change the stage"
                    );
                    assert_eq!(*captures.lock(), 1, "the owner captured exactly once");
                    trace.record(
                        "server",
                        "one capture staged six sections, all still staged",
                    );
                    server.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut ready = ready_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind("client", credentials, seed + 1).await;
                    let peer = ClusterNodeName::parse("server").assured("fixture node is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        peer.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    wait_for_connection(&client, &peer).await;
                    let coordination = client
                        .next_coordination_identity()
                        .assured("fixture can allocate coordination identity");
                    client
                        .request(
                            &peer,
                            CaptureDomainStateRequest {
                                coordination: coordination.clone(),
                                domain: domain(),
                                revision: 1,
                                quiesced: true,
                                purpose: CapturePurpose::Stage,
                            },
                        )
                        .await
                        .assured("capture request arrives")
                        .assured("fixture capture succeeds");
                    assert_complete_inventory(&client, &peer, &coordination).await;
                    trace.record("client", "six sections staged and listed");
                    turmoil::partition("client", "server");
                    assert_inventory_deadline(&client, &peer, &coordination).await;
                    trace.record("client", "partitioned inventory reached its deadline");
                    turmoil::repair("client", "server");
                    wait_for_liveness_recovery(&client, &peer).await;
                    assert_complete_inventory(&client, &peer, &coordination).await;
                    trace.record("client", "repaired link listed the unchanged stage");
                    turmoil::hold("client", "server");
                    assert_inventory_deadline(&client, &peer, &coordination).await;
                    trace.record("client", "held inventory reached its deadline");
                    turmoil::release("client", "server");
                    wait_for_liveness_recovery(&client, &peer).await;
                    assert_complete_inventory(&client, &peer, &coordination).await;
                    trace.record("client", "released link listed the unchanged stage");
                    done.send_replace(true);
                    client.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(TRANSFER_DEADLINE, async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished.changed().await.assured("fixture hosts stay alive");
                }
            })
            .await
            .assured("the disrupted inventories finish within the simulated deadline");
            Ok(())
        });
    })
}

fn exercise_backup_section(run: ScenarioRun, sections: SectionSet) -> Result<(), SimulationError> {
    let seed = run.seed();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    let server_trace = run.trace();
    let client_trace = run.trace();
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    let staged = StdArc::new(Mutex::new(BTreeSet::<usize>::new()));
                    let installed = register_install_receiver(&server, sections);
                    let capture_stage = staged.clone();
                    server
                        .register_handler::<CaptureDomainStateRequest, _, _>(move |_, _| {
                            let staged = capture_stage.clone();
                            async move {
                                *staged.lock() = (0..SECTION_COUNT).collect();
                                Ok(DomainStateCapture::Staged)
                            }
                        })
                        .assured("capture handler registers");
                    let inventory_stage = staged.clone();
                    server
                        .register_handler::<CaptureInventoryRequest, _, _>(move |_, _| {
                            let staged = inventory_stage.clone();
                            async move {
                                Ok(staged
                                    .lock()
                                    .iter()
                                    .map(|index| CapturedSectionInventory {
                                        path: sections.path(*index),
                                        length: u64::try_from(SECTION_BYTES)
                                            .assured("fixture length fits"),
                                        digest: section_digest(*index),
                                        kind: sections.kind(*index),
                                    })
                                    .collect())
                            }
                        })
                        .assured("inventory handler registers");
                    let fetch_stage = staged.clone();
                    let executor = Executor::default();
                    server
                        .register_stream_handler::<FetchCapturedSection, _, _>(move |_, request| {
                            let staged = fetch_stage.clone();
                            let executor = executor.clone();
                            async move {
                                if request.path == "state/stalled.bin" {
                                    std::future::pending::<()>().await;
                                }
                                let index = (0..SECTION_COUNT)
                                    .find(|index| sections.path(*index) == request.path)
                                    .filter(|index| staged.lock().remove(index))
                                    .ok_or_else(|| {
                                        StreamHandlerError::new("capture stage is absent")
                                    })?;
                                let length =
                                    u64::try_from(SECTION_BYTES).assured("fixture length fits");
                                Ok(StreamingResponse::new(
                                    length,
                                    stream::unfold(
                                        (SECTION_BYTES, executor),
                                        move |(remaining, executor)| async move {
                                            if remaining == 0 {
                                                return None;
                                            }
                                            let size = remaining.min(CHUNK_BYTES);
                                            let chunk = executor
                                                .try_charge_owned(
                                                    MemoryClass::Bulk,
                                                    vec![section_byte(index); size],
                                                )
                                                .map_err(StreamHandlerError::with_cause);
                                            Some((chunk, (remaining - size, executor)))
                                        },
                                    ),
                                ))
                            }
                        })
                        .assured("section handler registers");
                    server
                        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
                            LivenessResponse {
                                peer: context.peer_node_id().clone(),
                            }
                        })
                        .assured("liveness handler registers");
                    server.replace_live_nodes(&BTreeSet::from([
                        server.node_id().clone(),
                        ClusterNodeName::parse("client").assured("fixture node is valid"),
                    ]));
                    ready.send_replace(true);
                    if !*done.borrow() {
                        nervix_primitives::time::timeout(TRANSFER_DEADLINE, done.changed())
                            .await
                            .assured("the partitioned fetch finishes within its deadline")
                            .assured("the fixture client remains alive");
                    }
                    assert!(
                        staged.lock().is_empty(),
                        "the verified fetch consumes the stage"
                    );
                    assert!(installed.lock().published);
                    trace.record(
                        "server",
                        "six captured sections consumed and installed once",
                    );
                    server.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut ready = ready_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind("client", credentials, seed + 1).await;
                    let peer = ClusterNodeName::parse("server").assured("fixture node is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        peer.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    wait_for_connection(&client, &peer).await;
                    let coordination = client
                        .next_coordination_identity()
                        .assured("fixture can allocate coordination identity");
                    let forged = CoordinationIdentity::new(
                        client.node_id().clone(),
                        coordination.process_epoch() ^ 1,
                        coordination.sequence(),
                    );
                    let rejected = client
                        .request(
                            &peer,
                            CaptureDomainStateRequest {
                                coordination: forged.clone(),
                                domain: domain(),
                                revision: 1,
                                quiesced: true,
                                purpose: CapturePurpose::Stage,
                            },
                        )
                        .await;
                    assert!(
                        rejected.is_err(),
                        "a forged capture must fail at authentication"
                    );
                    let missing = client
                        .request(
                            &peer,
                            CaptureInventoryRequest {
                                coordination: coordination.clone(),
                                domain: domain(),
                            },
                        )
                        .await
                        .assured("authenticated inventory succeeds")
                        .assured("fixture inventory succeeds");
                    assert!(
                        missing.is_empty(),
                        "rejected capture did not stage a section"
                    );
                    client
                        .request(
                            &peer,
                            CaptureDomainStateRequest {
                                coordination: coordination.clone(),
                                domain: domain(),
                                revision: 1,
                                quiesced: true,
                                purpose: CapturePurpose::Stage,
                            },
                        )
                        .await
                        .assured("capture request arrives")
                        .assured("fixture capture succeeds");
                    let inventory = client
                        .request(
                            &peer,
                            CaptureInventoryRequest {
                                coordination: coordination.clone(),
                                domain: domain(),
                            },
                        )
                        .await
                        .assured("inventory request arrives")
                        .assured("fixture inventory succeeds");
                    assert_eq!(inventory.len(), SECTION_COUNT);
                    assert_eq!(
                        inventory[0].length,
                        u64::try_from(SECTION_BYTES).assured("fixture length fits")
                    );
                    assert!(
                        client
                            .request_stream(&peer, fetch(sections, forged))
                            .await
                            .is_err(),
                        "a forged fetch must fail before its handler consumes the section"
                    );
                    trace.record("client", "forged capture and fetch rejected");
                    let stalled = FetchCapturedSection {
                        path: "state/stalled.bin".to_string(),
                        ..fetch(sections, coordination.clone())
                    };
                    // A live owner that does not answer holds the fetch until the backup's own
                    // ceiling, which bounds every fetch of the backup.
                    let started = turmoil::elapsed();
                    let stalled_fetch = client
                        .request_stream_by(
                            &peer,
                            stalled,
                            nervix_interconnect::ExchangeDeadline::OperationCeiling(
                                nervix_primitives::time::Instant::now() + INVENTORY_CEILING,
                            ),
                        )
                        .await;
                    assert!(
                        stalled_fetch.is_err(),
                        "a stalled fetch must fail at the backup's ceiling"
                    );
                    assert!(turmoil::elapsed() >= started + INVENTORY_CEILING);
                    trace.record("client", "stalled fetch reached the backup's ceiling");
                    turmoil::partition("client", "server");
                    assert!(
                        client
                            .request_stream_by(
                                &peer,
                                fetch(sections, coordination.clone()),
                                nervix_interconnect::ExchangeDeadline::OperationCeiling(
                                    nervix_primitives::time::Instant::now() + INVENTORY_CEILING,
                                ),
                            )
                            .await
                            .is_err(),
                        "a partitioned fetch fails by liveness or the backup's ceiling"
                    );
                    trace.record("client", "partitioned fetch failed");
                    turmoil::repair("client", "server");
                    wait_for_liveness_recovery(&client, &peer).await;
                    let mut offset = 0;
                    // The partition dropped what the owner still had in flight on the bulk
                    // connection the partitioned fetch used, and the simulated TCP never resends
                    // it, so that connection can stay half-open after the repair until the client
                    // next writes to it. Liveness recovers on the management pool, so the first
                    // fetch after the repair can be the write that finds the bulk connection
                    // ended: it fails with that connection, and the next opening dials afresh.
                    let closed_before_repaired_fetch = closed_bulk_connections(&client);
                    for (index, section) in inventory.iter().enumerate() {
                        let request = || FetchCapturedSection {
                            path: section.path.clone(),
                            ..fetch(sections, coordination.clone())
                        };
                        let opened = client.request_stream(&peer, request()).await;
                        let mut stream = match opened {
                            Ok(stream) => stream,
                            Err(error)
                                if index == 0
                                    && matches!(
                                        error.current_context(),
                                        RequestError::Stream { .. }
                                    ) =>
                            {
                                wait_for_closed_bulk_connection(
                                    &client,
                                    closed_before_repaired_fetch,
                                )
                                .await;
                                trace.record(
                                    "client",
                                    "the first repaired fetch found the half-open bulk connection",
                                );
                                client
                                    .request_stream(&peer, request())
                                    .await
                                    .assured("a repaired fetch opens on a fresh bulk connection")
                            }
                            Err(error) => {
                                panic!("repaired fetch {index} failed to open: {error:?}")
                            }
                        };
                        assert_eq!(stream.content_length(), section.length);
                        let mut hash = blake3::Hasher::new();
                        let mut length = 0;
                        while let Some(bytes) = stream
                            .next_chunk()
                            .await
                            .assured("bounded section chunk arrives")
                        {
                            assert!(bytes.len() <= CHUNK_BYTES);
                            assert!(bytes.iter().all(|byte| *byte == section_byte(index)));
                            hash.update(bytes.as_ref());
                            length += u64::try_from(bytes.len()).assured("bounded chunk fits");
                            offset += u64::try_from(bytes.len()).assured("bounded chunk fits");
                        }
                        assert_eq!(length, section.length);
                        assert_eq!(hash.finalize().as_bytes(), &section.digest);
                    }
                    assert_eq!(
                        offset,
                        u64::try_from(CONTAINER_BYTES).assured("fixture length fits")
                    );
                    // Complete capture before installation begins, as the production archive
                    // staging boundary does.
                    begin_install(&client, &peer, &coordination, sections).await;
                    let mut offset = 0;
                    for index in 0..SECTION_COUNT {
                        for _ in 0..SECTION_BYTES / CHUNK_BYTES {
                            install_action(
                                &client,
                                &peer,
                                &coordination,
                                InstallRestoredStateAction::Chunk {
                                    offset,
                                    payload: vec![section_byte(index); CHUNK_BYTES],
                                },
                            )
                            .await;
                            offset += u64::try_from(CHUNK_BYTES).assured("bounded chunk fits");
                        }
                    }
                    publish_install(&client, &peer, &coordination).await;
                    trace.record(
                        "client",
                        "36 MiB capture verified and installed after repair",
                    );
                    done.send_replace(true);
                    client.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(TRANSFER_DEADLINE, async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished.changed().await.assured("fixture hosts stay alive");
                }
            })
            .await
            .assured("backup transfer finishes within its extended simulated deadline");
            Ok(())
        });
    })
}

#[test]
fn restart_during_backup_transfer_discards_the_process_stage() {
    Scenario {
        name: "backup owner restart",
        fault_plan: "restart the capture owner and install receiver after the first 64 KiB chunk; \
                     reconnect and install all 36 MiB under a new complete transfer",
        seeds: &[102],
    }
    .check(backup_transfer_config, exercise_backup_restart);
}

fn exercise_backup_restart(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (first_chunk_tx, first_chunk_rx) = watch::channel(false);
    let (restarted_tx, restarted_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    let server_trace = run.trace();
    let client_trace = run.trace();
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let mut first_chunk = first_chunk_rx.clone();
            let restarted = restarted_tx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind("server", credentials.clone(), seed).await;
                    let interrupted_install =
                        register_install_receiver(&server, SectionSet::Materialized);
                    let executor = Executor::default();
                    server
                        .register_stream_handler::<FetchCapturedSection, _, _>(move |_, _| {
                            let executor = executor.clone();
                            async move {
                                let charged = executor
                                    .try_charge_owned(
                                        MemoryClass::Bulk,
                                        vec![section_byte(0); CHUNK_BYTES],
                                    )
                                    .map_err(StreamHandlerError::with_cause)?;
                                let chunks = stream::once(async move {
                                    Ok::<_, Report<StreamHandlerError>>(charged)
                                })
                                .chain(stream::pending::<
                                    Result<ChargedBytes, Report<StreamHandlerError>>,
                                >());
                                Ok(StreamingResponse::new(
                                    u64::try_from(CONTAINER_BYTES).assured("fixture length fits"),
                                    chunks,
                                ))
                            }
                        })
                        .assured("first owner registers fetch");
                    server.replace_live_nodes(&BTreeSet::from([
                        server.node_id().clone(),
                        ClusterNodeName::parse("client").assured("fixture node is valid"),
                    ]));
                    ready.send_replace(true);
                    wait_for(&mut first_chunk).await;
                    assert_eq!(
                        interrupted_install
                            .lock()
                            .incoming
                            .as_ref()
                            .assured("the first install chunk reached the receiver")
                            .0,
                        u64::try_from(CHUNK_BYTES).assured("bounded chunk fits")
                    );
                    server.shutdown(super::teardown_ceiling()).await;
                    trace.record("server", "owner and receiver process ended mid-transfer");
                    let replacement = bind("server", credentials, seed + 2).await;
                    let replacement_install =
                        register_install_receiver(&replacement, SectionSet::Materialized);
                    replacement
                        .register_stream_handler::<FetchCapturedSection, _, _>(|_, _| async {
                            Err(Report::new(StreamHandlerError::new(
                                "capture stage was discarded",
                            )))
                        })
                        .assured("replacement owner registers fetch");
                    replacement
                        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
                            LivenessResponse {
                                peer: context.peer_node_id().clone(),
                            }
                        })
                        .assured("replacement owner registers liveness");
                    replacement.replace_live_nodes(&BTreeSet::from([
                        replacement.node_id().clone(),
                        ClusterNodeName::parse("client").assured("fixture node is valid"),
                    ]));
                    restarted.send_replace(true);
                    if !*done.borrow() {
                        nervix_primitives::time::timeout(TRANSFER_DEADLINE, done.changed())
                            .await
                            .assured("replacement receives a complete bounded transfer")
                            .assured("fixture client remains alive");
                    }
                    assert!(replacement_install.lock().published);
                    replacement.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut ready = ready_rx.clone();
            let first_chunk = first_chunk_tx.clone();
            let mut restarted = restarted_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind("client", credentials, seed + 1).await;
                    let peer = ClusterNodeName::parse("server").assured("fixture node is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        peer.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    let coordination = client
                        .next_coordination_identity()
                        .assured("fixture can allocate coordination identity");
                    begin_install(&client, &peer, &coordination, SectionSet::Materialized).await;
                    install_action(
                        &client,
                        &peer,
                        &coordination,
                        InstallRestoredStateAction::Chunk {
                            offset: 0,
                            payload: vec![section_byte(0); CHUNK_BYTES],
                        },
                    )
                    .await;
                    trace.record("client", "first bounded install chunk acknowledged");
                    let mut body = client
                        .request_stream(
                            &peer,
                            fetch(SectionSet::Materialized, coordination.clone()),
                        )
                        .await
                        .assured("first owner's fetch opens");
                    assert_eq!(
                        body.content_length(),
                        u64::try_from(CONTAINER_BYTES).assured("fixture length fits")
                    );
                    let mut first = Vec::with_capacity(CHUNK_BYTES);
                    while first.len() < CHUNK_BYTES {
                        let chunk = body
                            .next_chunk()
                            .await
                            .assured("first bounded chunk arrives")
                            .assured("first owner produces its declared chunk");
                        first.extend_from_slice(chunk.as_ref());
                    }
                    assert_eq!(first.len(), CHUNK_BYTES);
                    assert!(first.iter().all(|byte| *byte == section_byte(0)));
                    first_chunk.send_replace(true);
                    wait_for(&mut restarted).await;
                    assert!(
                        body.next_chunk().await.is_err(),
                        "an interrupted transfer cannot report a complete section"
                    );
                    drop(body);
                    trace.record("client", "incomplete transfer rejected");
                    wait_for_liveness_recovery(&client, &peer).await;
                    assert!(
                        client
                            .request_stream(
                                &peer,
                                fetch(SectionSet::Materialized, coordination.clone())
                            )
                            .await
                            .is_err(),
                        "the replacement owner has no stage from the first process"
                    );
                    trace.record("client", "replacement owner did not resurrect section");
                    assert!(
                        client
                            .request(
                                &peer,
                                install_request(
                                    coordination.clone(),
                                    InstallRestoredStateAction::Finish
                                )
                            )
                            .await
                            .assured("replacement receives finish")
                            .is_err(),
                        "a replacement receiver cannot finish the preceding process's partial \
                         install"
                    );
                    begin_install(&client, &peer, &coordination, SectionSet::Materialized).await;
                    let mut offset = 0;
                    for index in 0..SECTION_COUNT {
                        for _ in 0..SECTION_BYTES / CHUNK_BYTES {
                            install_action(
                                &client,
                                &peer,
                                &coordination,
                                InstallRestoredStateAction::Chunk {
                                    offset,
                                    payload: vec![section_byte(index); CHUNK_BYTES],
                                },
                            )
                            .await;
                            offset += u64::try_from(CHUNK_BYTES).assured("bounded chunk fits");
                        }
                    }
                    publish_install(&client, &peer, &coordination).await;
                    trace.record(
                        "client",
                        "replacement receiver published the complete 36 MiB transfer",
                    );
                    done.send_replace(true);
                    client.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(TRANSFER_DEADLINE, async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("fixture hosts remain alive");
                }
            })
            .await
            .assured("receiver restart and complete transfer finish within their bound");
            Ok(())
        });
    })
}
