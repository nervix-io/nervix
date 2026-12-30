//! Layer: test harness outside the product layer order.
//! Owns: typed materialized, collected-window, inferencer, correlator and held-row branch state
//!   transfer across a partition, repair and transport-owner replacement. Native frame properties
//!   qualify their representation; the window fixture additionally compares complete nested Arrow
//!   lists, and the reorderer fixture every held row with its place and its order key.
//! May depend on: the production interconnect, shared simulation driver and Arrow fixtures.
//! Must not know: server graphs, materialized snapshot decoding or disk durability.

use arrow_array::{Array as _, ArrayRef, FixedSizeListArray, Int64Array, StringArray, UInt64Array};
use error_stack::Report;
use futures_util::stream;
use nervix_interconnect::{
    FetchStateCheckpoint, IncomingByteStream, ReadStateTablePage, RequestError,
    StateCheckpointRead, StateTableCopies, StreamHandlerError, StreamingResponse,
};
use nervix_models::{
    PartitionEpochNumber, RemoteRuntimeField, RemoteRuntimeValue, ResolvedParametrizerPartitions,
    StatePartitioning, StateTableRef, Unit,
};

use super::*;

fn large_arrow_batch() -> Vec<u8> {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("value", DataType::Int32, false),
        Field::new("guest_save", DataType::Utf8, false),
    ]));
    let values: arrow_array::ArrayRef = StdArc::new(Int32Array::from(vec![7, 11, 13]));
    let save = "x".repeat(3 * 1024 * 1024);
    let saves: arrow_array::ArrayRef =
        StdArc::new(arrow_array::StringArray::from(vec![save.as_str(), "", ""]));
    let batch = RecordBatch::try_new(schema.clone(), vec![values, saves])
        .assured("large fixture columns match their Arrow schema");
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &schema)
        .assured("large fixture Arrow schema can be encoded");
    writer.write(&batch).assured("large fixture can be encoded");
    writer.finish().assured("large fixture stream can finish");
    assert!(bytes.len() > 2 * 1024 * 1024);
    bytes
}

fn placement(tenant: &str) -> StatePlacementEnvelope {
    StatePlacementEnvelope {
        domain: DomainName::parse("simulated").assured("valid fixture domain"),
        state: RuntimeState::MaterializedRelay {
            schema: SchemaFingerprint::from_digest([7; 32]),
        },
        kind: ModelKind::Relay,
        identifier: ModelName::parse("profiles").assured("valid fixture relay"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: nervix_models::RemoteBranchKey::Direct(Box::new([RemoteRuntimeField {
            name: "tenant".to_string(),
            value: RemoteRuntimeValue::String(tenant.to_string()),
        }])),
    }
}

/// Transport qualification treats checkpoint bytes as opaque. Native framing has its own
/// production-owner codec properties; this fixture distinguishes both branch and revision.
#[derive(Clone, Copy)]
enum CheckpointFixture {
    Materialized,
    MaterializedPage,
    Inferencer,
    Correlator,
    Window,
    Reorderer,
}
impl CheckpointFixture {
    fn placement(self, tenant: &str) -> StatePlacementEnvelope {
        let mut placement = placement(tenant);
        match self {
            Self::Materialized | Self::MaterializedPage => {}
            Self::Inferencer => {
                placement.state = RuntimeState::Inferencer {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                    model: nervix_models::InferencerModelFingerprint::from_digest([9; 32]),
                };
                placement.kind = ModelKind::Inferencer;
                placement.identifier = ModelName::parse("running").assured("valid inferencer name");
            }
            Self::Correlator => {
                placement.state = RuntimeState::Correlator {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                };
                placement.kind = ModelKind::Correlator;
                placement.identifier =
                    ModelName::parse("settle_orders").assured("valid correlator name");
            }
            Self::Window => {
                placement.state = RuntimeState::WindowProcessor {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                };
                placement.kind = ModelKind::WindowProcessor;
                placement.identifier = ModelName::parse("collected").assured("valid window name");
            }
            Self::Reorderer => {
                placement.state = RuntimeState::Reorderer {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                };
                placement.kind = ModelKind::Reorderer;
                placement.identifier = ModelName::parse("by_time").assured("valid reorderer name");
            }
        }
        placement
    }
    fn payload(self, tenant: &str, revision: u64) -> Vec<u8> {
        match self {
            Self::Materialized | Self::MaterializedPage => large_arrow_batch(),
            Self::Inferencer | Self::Correlator => {
                let branch = if tenant == "acme" { 11_u8 } else { 110_u8 };
                let mut payload = vec![branch; 3 * 1024 * 1024];
                payload[..size_of::<u64>()].copy_from_slice(&revision.to_le_bytes());
                payload
            }
            Self::Window => Self::encoded(&Self::window_batch(tenant, revision)),
            Self::Reorderer => Self::encoded(&Self::held_rows_batch(tenant, revision)),
        }
    }

    fn encoded(batch: &RecordBatch) -> Vec<u8> {
        let mut payload = Vec::new();
        let mut writer = StreamWriter::try_new(&mut payload, &batch.schema())
            .assured("the fixture has a complete Arrow schema");
        writer.write(batch).assured("the fixture columns encode");
        writer.finish().assured("the fixture stream finishes");
        payload
    }

    /// The rows one reorderer branch holds at one generation, in the order they arrived, each with
    /// what orders it. The second generation released the branch's first row and holds a new one.
    /// Padding ensures the transport fault interrupts a multi-chunk stream.
    fn held_rows_batch(tenant: &str, revision: u64) -> RecordBatch {
        let (arrivals, keys) = match (tenant, revision) {
            ("acme", 1) => ([0_u64, 1, 2], [30_i64, 10, 20]),
            ("acme", 2) => ([1, 2, 3], [10, 20, 15]),
            ("beta", 1) => ([0, 1, 2], [3000, 2000, 1000]),
            ("beta", 2) => ([1, 2, 3], [2000, 1000, 500]),
            _ => unreachable!("the fixture has two branches and two generations"),
        };
        let schema = StdArc::new(Schema::new(vec![
            Field::new("held.arrival_sequence", DataType::UInt64, false),
            Field::new("key.sequence", DataType::Int64, true),
            Field::new("body", DataType::Utf8, false),
        ]));
        let arrivals: ArrayRef = StdArc::new(UInt64Array::from(arrivals.to_vec()));
        let bodies = keys.map(|key| format!("{key}:").repeat(300_000));
        let keys: ArrayRef = StdArc::new(Int64Array::from(keys.to_vec()));
        let bodies: ArrayRef = StdArc::new(StringArray::from(bodies.to_vec()));
        RecordBatch::try_new(schema, vec![arrivals, keys, bodies])
            .assured("every held row has its arrival, its key and its body")
    }

    /// The complete scalar and list-argument sequences, distinct at each branch and generation.
    /// Padding ensures the transport fault interrupts a multi-chunk stream.
    fn window_batch(tenant: &str, revision: u64) -> RecordBatch {
        let values = match (tenant, revision) {
            ("acme", 1) => [10_i64, 20, 30],
            ("acme", 2) => [110, 120, 130],
            ("beta", 1) => [1000, 2000, 3000],
            ("beta", 2) => [1100, 2100, 3100],
            _ => unreachable!("the fixture has two branches and two generations"),
        };
        let pairs = values.map(|value| {
            [
                value,
                value
                    .checked_add(1)
                    .assured("fixture values are at most 3100"),
            ]
        });
        let scalar_values: ArrayRef = StdArc::new(Int64Array::from(values.to_vec()));
        let scalar = FixedSizeListArray::try_new(
            StdArc::new(Field::new("item", DataType::Int64, false)),
            3,
            scalar_values,
            None,
        )
        .assured("the scalar sequence has exactly three values");
        let pair_values: ArrayRef = StdArc::new(Int64Array::from(
            pairs.into_iter().flatten().collect::<Vec<_>>(),
        ));
        let pairs = FixedSizeListArray::try_new(
            StdArc::new(Field::new("item", DataType::Int64, false)),
            2,
            pair_values,
            None,
        )
        .assured("each retained argument has exactly two elements");
        let pair_type = pairs.data_type().clone();
        let pair_values: ArrayRef = StdArc::new(pairs);
        let nested = FixedSizeListArray::try_new(
            StdArc::new(Field::new("item", pair_type, false)),
            3,
            pair_values,
            None,
        )
        .assured("the nested sequence has exactly three retained arguments");
        let schema = StdArc::new(Schema::new(vec![
            Field::new("values", scalar.data_type().clone(), false),
            Field::new("pairs", nested.data_type().clone(), false),
            Field::new("padding", DataType::Utf8, false),
        ]));
        let scalar: ArrayRef = StdArc::new(scalar);
        let nested: ArrayRef = StdArc::new(nested);
        let padding: ArrayRef = StdArc::new(StringArray::from(vec!["x".repeat(3 * 1024 * 1024)]));
        RecordBatch::try_new(schema, vec![scalar, nested, padding])
            .assured("all sequence columns describe one complete window")
    }

    /// Asserts that `payload` decodes to the complete rows of the branch at the generation, for a
    /// fixture whose payload holds a processor's rows.
    fn assert_retained_rows(self, payload: &[u8], tenant: &str, revision: u64) {
        let expected = match self {
            Self::Window => Self::window_batch(tenant, revision),
            Self::Reorderer => Self::held_rows_batch(tenant, revision),
            Self::Materialized | Self::MaterializedPage | Self::Inferencer | Self::Correlator => {
                return;
            }
        };
        let mut reader = StreamReader::try_new(Cursor::new(payload), None)
            .assured("a transferred copy keeps its Arrow framing");
        let batch = reader
            .next()
            .assured("the copy has one batch")
            .assured("all scalar and nested columns decode");
        assert_eq!(batch, expected);
        assert!(reader.next().is_none(), "no retained rows are duplicated");
    }
}

fn serve(transport: &Transport, revision: u64, fixture: CheckpointFixture) {
    transport
        .register_handler::<StateSyncRequest, _, _>(move |context, request| async move {
            assert_eq!(context.peer_node_id().as_str(), "client");
            assert!(
                request.placement == fixture.placement("acme")
                    || request.placement == fixture.placement("beta")
            );
            assert_eq!(
                request.after,
                Some(nervix_models::CheckpointRevision::new(
                    nervix_models::CheckpointLineage::new(0),
                    revision - 1,
                ))
            );
            let tenant = if request.placement == fixture.placement("acme") {
                "acme"
            } else {
                "beta"
            };
            let payload = fixture.payload(tenant, revision);
            StateSyncResponse {
                result: Ok(Some(StateSnapshotEnvelope {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: revision,
                    length: u64::try_from(payload.len()).assured("batch length fits u64"),
                    digest: *blake3::hash(&payload).as_bytes(),
                })),
            }
        })
        .assured("one typed state handler per owner lifetime");
    let executor = Executor::default();
    transport
        .register_stream_handler::<FetchStateCheckpoint, _, _>(move |context, request| {
            let executor = executor.clone();
            async move {
                assert_eq!(context.peer_node_id().as_str(), "client");
                assert_eq!(request.lsm, revision);
                assert!(
                    request.placement == fixture.placement("acme")
                        || request.placement == fixture.placement("beta")
                );
                let tenant = if request.placement == fixture.placement("acme") {
                    "acme"
                } else {
                    "beta"
                };
                let payload = fixture.payload(tenant, revision);
                let length = u64::try_from(payload.len()).assured("batch length fits u64");
                let bytes = executor
                    .charge_owned(nervix_execution::DataKind::Transfer, payload)
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    length,
                    stream::unfold((bytes, 0), |(bytes, offset)| async move {
                        if offset >= bytes.len() {
                            return None;
                        }
                        if offset != 0 {
                            // Give the client a deterministic turn to interrupt a live stream
                            // after its first chunk, rather than racing a buffered response.
                            nervix_primitives::time::sleep(Duration::from_millis(2)).await;
                        }
                        let end = offset.saturating_add(64 * 1024).min(bytes.len());
                        let chunk = bytes
                            .slice(offset, end)
                            .assured("a bounded chunk is inside the fixture allocation");
                        Some((Ok(chunk), (bytes, end)))
                    }),
                ))
            }
        })
        .assured("one typed checkpoint stream handler per owner lifetime");
    let executor = Executor::default();
    transport
        .register_stream_handler::<ReadStateTablePage, _, _>(move |context, request| {
            let executor = executor.clone();
            async move {
                assert_eq!(context.peer_node_id().as_str(), "client");
                assert_eq!(request, page_request("server", revision));
                let payload = large_arrow_batch();
                let max_bytes = usize::try_from(request.max_bytes).assured("the bound fits usize");
                assert!(payload.len() <= max_bytes);
                let bytes = executor
                    .charge_owned(MemoryClass::Commands, payload)
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    u64::try_from(bytes.len()).assured("fixture size"),
                    stream::unfold((bytes, 0), |(bytes, offset)| async move {
                        if offset >= bytes.len() {
                            return None;
                        }
                        if offset != 0 {
                            nervix_primitives::time::sleep(Duration::from_millis(2)).await;
                        }
                        let end = offset.saturating_add(64 * 1024).min(bytes.len());
                        let chunk = bytes.slice(offset, end).assured("bounded fixture chunk");
                        Some((Ok(chunk), (bytes, end)))
                    }),
                ))
            }
        })
        .assured("one inspection page handler per owner lifetime");
    transport.replace_live_nodes(&BTreeSet::from([
        ClusterNodeName::parse("server").assured("valid fixture node"),
        ClusterNodeName::parse("client").assured("valid fixture node"),
    ]));
}

fn checkpoint_config(seed: u64) -> SimulationConfig {
    let mut simulation = config(seed);
    // One bulk fetch can reach its sixty-second deadline before connection recovery begins.
    simulation.bounds.simulated_duration = Duration::from_secs(180);
    simulation.bounds.max_steps = NonZeroUsize::new(200_000).assured("the step bound is nonzero");
    simulation.bounds.wall_duration = Duration::from_secs(120);
    simulation
}

async fn wait_for_transfer(signal: &mut watch::Receiver<bool>) {
    if !*signal.borrow() {
        nervix_primitives::time::timeout(Duration::from_secs(120), signal.changed())
            .await
            .assured("the checkpoint transfer completes within the simulated deadline")
            .assured("the transfer peer remains alive");
    }
}

#[test]
fn materialized_branch_state_transfers_reconnect_to_the_replacement_owner() {
    Scenario {
        name: "materialized state owner replacement",
        fault_plan: "partition the first multi-chunk fetch after one chunk and recover it after \
                     repair, transfer two typed branches, replace the owner transport and repeat",
        seeds: &[51, 53],
    }
    .check(checkpoint_config, exchange);
}

fn exchange(run: ScenarioRun) -> Result<(), SimulationError> {
    exchange_fixture(run, CheckpointFixture::Materialized)
}

#[test]
fn materialized_inspection_pages_recover_after_partition_and_lost_stream_chunks() {
    Scenario {
        name: "bounded materialized inspection page",
        fault_plan: "lose a page stream's remaining chunks under partition, repair, replace the \
                     transport, then read a bounded page again",
        seeds: &[51],
    }
    .check(checkpoint_config, |run| {
        exchange_fixture(run, CheckpointFixture::MaterializedPage)
    });
}

/// The read of one page from the process that owns the fixture's records at `revision`.
fn page_request(owner: &str, revision: u64) -> ReadStateTablePage {
    let relay = RelayName::parse("profiles").assured("fixture relay");
    let owner = ClusterNodeName::parse(owner).assured("valid fixture node");
    let epoch = std::num::NonZeroU64::new(revision).assured("fixture revisions are positive");
    ReadStateTablePage {
        domain: DomainName::parse("simulated").assured("fixture domain"),
        table: StateTableRef::Relay(relay),
        unit: Unit::SINGLE,
        control_revision: revision,
        schema: SchemaFingerprint::from_digest([7; 32]),
        partitioning: StatePartitioning::Partitions {
            epoch: PartitionEpochNumber::new(epoch),
            count: ResolvedParametrizerPartitions::ONE,
        },
        copies: StateTableCopies::Held,
        names_every_branch: false,
        where_clause: None,
        after: None,
        until: None,
        max_rows: std::num::NonZeroU64::new(3).assured("three is positive"),
        max_bytes: 4 * 1024 * 1024,
        preferred_body_bytes: 4 * 1024 * 1024,
        examines_for: Duration::from_secs(5),
        target: ClusterNodeIdentity::new(owner, ClusterNodeIncarnation::new(revision)),
    }
}

async fn open_state_stream(
    client: &Transport,
    peer: &ClusterNodeName,
    revision: u64,
    tenant: &str,
    fixture: CheckpointFixture,
) -> Result<IncomingByteStream, Report<RequestError>> {
    if let CheckpointFixture::MaterializedPage = fixture {
        client
            .request_stream_waiting_until(
                peer,
                // The page may wait for others on both nodes as long as the read that asks for it.
                nervix_interconnect::ExchangeDeadline::Caller(
                    nervix_primitives::time::Instant::now() + Duration::from_secs(10),
                ),
                || page_request(peer.as_str(), revision),
            )
            .await
    } else {
        client
            .request_stream(
                peer,
                FetchStateCheckpoint {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    placement: fixture.placement(tenant),
                    lsm: revision,
                    read: StateCheckpointRead::Published,
                },
            )
            .await
    }
}

fn exchange_fixture(run: ScenarioRun, fixture: CheckpointFixture) -> Result<(), SimulationError> {
    let seed = run.seed();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (replaced_tx, replaced_rx) = watch::channel(false);
    let (replace_tx, replace_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    let server_trace = run.trace();
    let client_trace = run.trace();
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let replaced = replaced_tx.clone();
            let mut replace = replace_rx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let first = bind("server", credentials.clone(), seed).await;
                    serve(&first, 1, fixture);
                    ready.send_replace(true);
                    wait_for_transfer(&mut replace).await;
                    first.shutdown(super::teardown_ceiling()).await;
                    trace.record("server", "first materialized transport owner ended");
                    let current = bind("server", credentials, seed + 2).await;
                    serve(&current, 2, fixture);
                    replaced.send_replace(true);
                    wait_for_transfer(&mut done).await;
                    current.shutdown(super::teardown_ceiling()).await;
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
            let mut replaced = replaced_rx.clone();
            let replace = replace_tx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let executor = Executor::default();
                    let (client, _incoming) = bind_with_incoming_on(
                        "client",
                        credentials,
                        seed + 1,
                        TransportOptions::default(),
                        executor.clone(),
                    )
                    .await;
                    let peer = ClusterNodeName::parse("server").assured("valid fixture node");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        peer.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    for revision in [1, 2] {
                        let mut fault_snapshot = None;
                        for tenant in ["acme", "beta"] {
                            let snapshot =
                                nervix_primitives::time::timeout(Duration::from_secs(90), async {
                                    loop {
                                        let response = client
                                            .request(
                                                &peer,
                                                StateSyncRequest {
                                                    placement: fixture.placement(tenant),
                                                    after: Some(
                                                        nervix_models::CheckpointRevision::new(
                                                            nervix_models::CheckpointLineage::new(
                                                                0,
                                                            ),
                                                            revision - 1,
                                                        ),
                                                    ),
                                                },
                                            )
                                            .await;
                                        match response {
                                            Ok(response) => {
                                                break response
                                                    .result
                                                    .assured("typed state transfer succeeds")
                                                    .assured("the current owner has the branch");
                                            }
                                            Err(_) if revision == 2 => {
                                                nervix_primitives::task::yield_now().await
                                            }
                                            Err(error) => panic!(
                                                "the first owner failed to transfer a branch: \
                                                 {error}"
                                            ),
                                        }
                                    }
                                })
                                .await
                                .assured("replacement recovery is bounded by simulated time");
                            assert_eq!(snapshot.lsm, revision);
                            if revision == 1 && tenant == "acme" {
                                fault_snapshot = Some(snapshot.clone());
                            }
                            // The partition below drops what the first owner still had in
                            // flight on the bulk connection, and the simulated TCP never resends
                            // it, so that connection stays half-open after the repair. Its first
                            // request at the replacement revision can meet the replaced owner's
                            // reset; the next lease reconnects to the current owner.
                            let pressure = if matches!(fixture, CheckpointFixture::Materialized)
                                && revision == 1
                                && tenant == "beta"
                            {
                                let limits = executor.data_limits();
                                let data = executor
                                    .reserve(DataKind::Source, limits.data.as_u64())
                                    .await
                                    .assured("the receiver fills its normal memory");
                                let transfers = executor
                                    .reserve(DataKind::Transfer, limits.transfer_extra.as_u64())
                                    .await
                                    .assured("the receiver fills its transfer extra too");
                                Some((data, transfers))
                            } else {
                                None
                            };
                            let mut data = None;
                            let mut body = if let Some((normal, transfers)) = pressure {
                                let mut opening = std::pin::pin!(open_state_stream(
                                    &client, &peer, revision, tenant, fixture,
                                ));
                                nervix_primitives::time::timeout(Duration::from_secs(30), async {
                                    while executor.data_memory().waiting_of(DataKind::Transfer) == 0
                                    {
                                        assert!(futures_util::poll!(opening.as_mut()).is_pending());
                                        nervix_primitives::time::sleep(Duration::from_millis(1))
                                            .await;
                                    }
                                })
                                .await
                                .assured(
                                    "the receiver cannot start the copy until it backs the window",
                                );
                                drop(transfers);
                                data = Some(normal);
                                opening
                                    .await
                                    .assured("the copy opens after its transfer room returns")
                            } else {
                                nervix_primitives::time::timeout(Duration::from_secs(90), async {
                                    loop {
                                        let opened = open_state_stream(
                                            &client, &peer, revision, tenant, fixture,
                                        )
                                        .await;
                                        match opened {
                                            Ok(body) => break body,
                                            Err(_) if revision == 2 => {
                                                nervix_primitives::task::yield_now().await
                                            }
                                            Err(error) => panic!(
                                                "the first owner failed to open a checkpoint \
                                                 stream: {error}"
                                            ),
                                        }
                                    }
                                })
                                .await
                                .assured("replacement recovery is bounded by simulated time")
                            };
                            assert_eq!(body.content_length(), snapshot.length);
                            let mut payload = Vec::new();
                            while let Some(chunk) = body
                                .next_chunk()
                                .await
                                .assured("the checkpoint stream completes")
                            {
                                payload.extend_from_slice(chunk.as_ref());
                            }
                            assert!(
                                payload == fixture.payload(tenant, revision),
                                "the typed state payload transfers unchanged"
                            );
                            assert_eq!(*blake3::hash(&payload).as_bytes(), snapshot.digest);
                            fixture.assert_retained_rows(&payload, tenant, revision);
                            if data.is_some() {
                                drop(body);
                                assert_eq!(
                                    executor.data_memory().total_bytes,
                                    executor.data_limits().data.as_u64(),
                                    "the full receiver got every byte and returned its transfer \
                                     room"
                                );
                            }
                            drop(data);
                            if let CheckpointFixture::Materialized
                            | CheckpointFixture::MaterializedPage = fixture
                            {
                                assert_eq!(decode_arrow(&payload), 3);
                            }
                        }
                        trace.record(
                            "client",
                            if revision == 1 {
                                "both materialized branches transferred"
                            } else {
                                "both branches transferred at the replacement revision"
                            },
                        );
                        if revision == 1 {
                            let snapshot =
                                fault_snapshot.assured("the first branch was transferred");
                            let mut interrupted =
                                open_state_stream(&client, &peer, snapshot.lsm, "acme", fixture)
                                    .await
                                    .assured("the checkpoint stream opens before the fault");
                            let first = interrupted
                                .next_chunk()
                                .await
                                .assured("the first frame arrives")
                                .assured("the checkpoint has more than one frame");
                            assert!(!first.is_empty() && first.len() <= 64 * 1024);
                            drop(first);
                            turmoil::partition("client", "server");
                            loop {
                                match interrupted.next_chunk().await {
                                    Err(_) => break,
                                    Ok(Some(_)) => {}
                                    Ok(None) => panic!("a partitioned checkpoint cannot complete"),
                                }
                            }
                            drop(interrupted);
                            trace.record("client", "partial checkpoint stream failed");
                            turmoil::repair("client", "server");
                            replace.send_replace(true);
                            wait_for(&mut replaced).await;
                        }
                    }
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
            nervix_primitives::time::timeout(Duration::from_secs(170), async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished.changed().await.assured("both hosts remain alive");
                }
            })
            .await
            .assured("both materialized transfer hosts finish after link repair");
            Ok(())
        });
    })
}

#[test]
fn inferencer_branch_state_transfers_reconnect_to_the_replacement_owner() {
    Scenario {
        name: "inferencer state owner replacement",
        fault_plan: "lose a multi-chunk inference checkpoint stream under partition, repair, \
                     replace the transport owner, and verify complete distinct branch and \
                     revision bytes",
        seeds: &[51, 53],
    }
    .check(checkpoint_config, |run| {
        exchange_fixture(run, CheckpointFixture::Inferencer)
    });
}

#[test]
fn correlator_branch_state_transfers_reconnect_to_the_replacement_owner() {
    Scenario {
        name: "correlator state owner replacement",
        fault_plan: "lose a multi-chunk copy of a branch's waiting records under partition, \
                     repair, replace the transport owner, and verify complete distinct branch and \
                     revision bytes",
        seeds: &[71, 73],
    }
    .check(checkpoint_config, |run| {
        exchange_fixture(run, CheckpointFixture::Correlator)
    });
}

#[test]
fn collected_window_sequences_survive_partition_and_owner_replacement() {
    Scenario {
        name: "collected window state owner replacement",
        fault_plan: "interrupt a multi-chunk collected-window generation under partition, repair \
                     and replace its transport owner, then compare complete scalar and nested \
                     list columns for both branches at both generations",
        seeds: &[61],
    }
    .check(checkpoint_config, |run| {
        exchange_fixture(run, CheckpointFixture::Window)
    });
}

#[test]
fn rows_a_reorderer_holds_survive_partition_and_owner_replacement() {
    Scenario {
        name: "reorderer held rows owner replacement",
        fault_plan: "interrupt a multi-chunk copy of held rows under partition, repair and \
                     replace its transport owner, then compare every row, its arrival sequence \
                     and its order key for both branches at both generations",
        seeds: &[67, 71],
    }
    .check(checkpoint_config, |run| {
        exchange_fixture(run, CheckpointFixture::Reorderer)
    });
}
