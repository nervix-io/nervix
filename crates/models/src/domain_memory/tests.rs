//! Tests of the figures a domain's memory report works out.

use nonzero_ext::nonzero;

use super::*;
use crate::{
    ClusterNodeIncarnation, GpuUuid, HeldMemoryReport, HeldPer, HoldingLimit, HttpIngestorEntity,
    Measured, MemoryRequest, ModelKind, ModelName, NodeMemoryPlanParts, OTEL_EXPORT_REQUEST,
    OtelEmitterEntity, PlannedHolding, PlannedHoldingKind, PlannedUnitRange, PlannedUnitRun,
    PlannedUnits, PulsarIngestorEntity, RunningCopies, SYSLOG_COMPLETED_FRAMES, SYSLOG_DATAGRAMS,
    SYSLOG_FRAME_ASSEMBLY, SyslogIngestorEntity, Timestamp, Unit, UnitsOnServer,
};

pub(super) const MIB: u64 = 1 << 20;

pub(super) fn server(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).expect("the test server name is valid")
}

pub(super) fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).expect("the test node name is valid"),
    )
}

pub(super) fn relay(name: &str) -> NodeRef {
    node(ModelKind::Relay, name)
}

/// The plan of a node with one unit on each of `servers`, by a request of one mebibyte.
pub(super) fn plan(node: NodeRef, servers: &[&str]) -> NodeMemoryPlan {
    let servers = servers
        .iter()
        .map(|name| {
            (
                server(name),
                UnitsOnServer {
                    units: nonzero!(1u64),
                    added: 0,
                },
            )
        })
        .collect();
    NodeMemoryPlan::new(NodeMemoryPlanParts {
        node,
        request: Some(MemoryRequest::new(nonzero!(1_048_576u64))),
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings: vec![PlannedHolding {
            kind: PlannedHoldingKind::Emission,
            per: HeldPer::Unit,
            limit: HoldingLimit::Bytes(2 * MIB),
        }],
        units: PlannedUnits::Scheduled {
            runs: vec![PlannedUnitRun {
                range: PlannedUnitRange::Single,
                branches: BTreeMap::new(),
                partitions: BTreeMap::new(),
                servers,
            }],
        },
    })
    .expect("the test plan is complete")
}

pub(super) fn shared(bytes: u64) -> NodeHoldings {
    NodeHoldings {
        shared_bytes: bytes,
        ..NodeHoldings::NOTHING
    }
}

pub(super) fn buffer(name: &str, measurement: BufferMeasurement) -> BufferMemory {
    BufferMemory {
        connector: "PULSAR".to_owned(),
        entity: "TOPIC".to_owned(),
        buffer: name.to_owned(),
        measurement,
        bound: "driver default, a receiver queue of 1000 messages".to_owned(),
        owners: BufferOwners::Independent {
            kind: crate::BufferOwner::TopicPartitionConsumer,
            count: None,
        },
        limits: Vec::new(),
    }
}

pub(super) fn unknown() -> BufferMeasurement {
    BufferMeasurement::Unknown
}

pub(super) fn row(node: &NodeRef, holdings: NodeHoldings) -> GraphNodeHoldings {
    GraphNodeHoldings {
        node: node.clone(),
        memory: PhysicalMemoryId::HostRam,
        holdings,
    }
}

/// What a server answers that holds `measured` for the domain in its RAM.
pub(super) fn reported(
    measured: MeasuredMemory,
    nodes: Vec<GraphNodeHoldings>,
) -> ServerDomainMemory {
    ServerDomainMemory::Reported {
        node: NodeMemoryReading {
            incarnation: ClusterNodeIncarnation::new(5),
            observed_at: Timestamp::from_unix_nanos(1_798_394_938_000_000_000),
            held: HeldMemoryReport {
                total_bytes: measured.known_bytes() + 2 * MIB,
                lines: Vec::new(),
            },
            data_limit_bytes: nonzero!(1_073_741_824u64),
            available_ram_bytes: Measured::Value(40 << 30),
            control_groups: Measured::Value(Vec::new()),
        },
        holdings: DomainHoldings {
            memories: vec![PhysicalHoldings {
                memory: PhysicalMemoryId::HostRam,
                measured,
            }],
            nodes,
        },
    }
}

pub(super) fn unavailable() -> ServerDomainMemory {
    replica_unavailable(&[])
}

/// A server without an answer that keeps a replica of each of `replicas`.
pub(super) fn replica_unavailable(replicas: &[NodeRef]) -> ServerDomainMemory {
    ServerDomainMemory::Unavailable {
        reason: "the node is not live".to_owned(),
        replicas: replicas.iter().cloned().collect(),
    }
}

pub(super) fn report(
    plans: Vec<NodeMemoryPlan>,
    servers: Vec<(&str, ServerDomainMemory)>,
) -> DomainMemory {
    DomainMemory {
        plans,
        crowded: Vec::new(),
        branches: Vec::new(),
        servers: servers
            .into_iter()
            .map(|(name, memory)| (server(name), memory))
            .collect(),
    }
}

fn host_total(memory: &DomainMemory) -> MeasuredMemory {
    memory.totals()[&PhysicalMemoryClass::Host]
}

fn gpu(number: u128) -> PhysicalMemoryId {
    PhysicalMemoryId::Gpu(
        GpuUuid::from_bytes(number.to_be_bytes())
            .expect("the test card has an identifier that is not nil"),
    )
}

#[test]
fn a_figure_is_a_part_as_soon_as_one_of_its_parts_is() {
    let exact = MeasuredMemory::Exactly(24 * MIB);
    assert_eq!(
        exact.plus(MeasuredMemory::Exactly(8 * MIB)),
        MeasuredMemory::Exactly(32 * MIB)
    );
    let partial = exact.plus(MeasuredMemory::AtLeast(0));
    assert_eq!(partial, MeasuredMemory::AtLeast(24 * MIB));
    assert_eq!(MeasuredMemory::NOTHING.plus(exact), exact);
    assert_eq!(partial.known_bytes(), 25_165_824);
}

#[test]
fn a_buffer_two_nodes_keep_counts_for_each_of_them_and_once_for_the_server() {
    let (left, right) = (relay("left"), relay("right"));
    let kept = |rows| {
        report(
            vec![plan(left.clone(), &["a"]), plan(right.clone(), &["a"])],
            vec![("a", reported(MeasuredMemory::Exactly(8 * MIB), rows))],
        )
    };
    let both = kept(vec![
        row(&left, shared(8 * MIB)),
        row(&right, shared(8 * MIB)),
    ]);
    for of_node in both.graph_nodes() {
        let held = of_node.held().expect("the server answered");
        assert_eq!(held[&PhysicalMemoryClass::Host].shared_bytes, 8 * MIB);
    }
    assert_eq!(host_total(&both), MeasuredMemory::Exactly(8 * MIB));
    // The last holder still keeps it by reference: nothing moved into its own memory.
    let last = kept(vec![row(&right, shared(8 * MIB))]);
    let nodes = last.graph_nodes();
    assert_eq!(
        nodes[0].held(),
        Some(BTreeMap::new()),
        "the first one holds nothing now"
    );
    let held = nodes[1].held().expect("the server answered");
    assert_eq!(held[&PhysicalMemoryClass::Host].own_bytes, 0);
    assert_eq!(held[&PhysicalMemoryClass::Host].shared_bytes, 8 * MIB);
    assert_eq!(host_total(&last), MeasuredMemory::Exactly(8 * MIB));
}

#[test]
fn copies_on_two_servers_add_up_and_a_missing_server_leaves_a_part() {
    let orders = relay("orders");
    let on_a = || {
        reported(
            MeasuredMemory::Exactly(24 * MIB),
            vec![row(&orders, shared(24 * MIB))],
        )
    };
    let complete = report(
        vec![plan(orders.clone(), &["a", "b"])],
        vec![
            ("a", on_a()),
            (
                "b",
                reported(
                    MeasuredMemory::Exactly(8 * MIB),
                    vec![row(&orders, shared(8 * MIB))],
                ),
            ),
        ],
    );
    assert_eq!(host_total(&complete), MeasuredMemory::Exactly(32 * MIB));
    let nodes = complete.graph_nodes();
    assert!(!nodes[0].has_unknown_server());
    let in_ram = |measured| BTreeMap::from([(PhysicalMemoryClass::Host, measured)]);
    assert_eq!(nodes[0].totals(), in_ram(MeasuredMemory::Exactly(32 * MIB)));

    let without_b = report(
        vec![plan(orders.clone(), &["a", "b"])],
        vec![("a", on_a()), ("b", unavailable())],
    );
    assert_eq!(host_total(&without_b), MeasuredMemory::AtLeast(24 * MIB));
    let nodes = without_b.graph_nodes();
    assert!(nodes[0].has_unknown_server());
    assert_eq!(nodes[0].totals(), in_ram(MeasuredMemory::AtLeast(24 * MIB)));
    let b = server("b");
    assert_eq!(nodes[0].servers[&b].held, HeldOnServer::NotKnown);
    assert_eq!(
        nodes[0].servers[&b].planned,
        Some(PlannedMemory::Exactly(MIB)),
        "the plan does not depend on an answer"
    );
}

#[test]
fn a_queue_nobody_measures_leaves_a_part_and_an_empty_measured_one_does_not() {
    let intake = node(ModelKind::Ingestor, "events_in");
    let with_queue = |measurement| {
        let mut holdings = shared(24 * MIB);
        holdings.buffers.push(buffer("receive_queue", measurement));
        holdings
    };
    assert_eq!(
        with_queue(unknown()).measured(),
        MeasuredMemory::AtLeast(25_165_824)
    );
    assert_eq!(
        with_queue(BufferMeasurement::Measured { bytes: 0 }).measured(),
        MeasuredMemory::Exactly(25_165_824)
    );
    // A measured buffer is a part of what the node holds alone, so its bytes are never added again.
    let mut filled = with_queue(BufferMeasurement::Measured { bytes: 2 * MIB });
    filled.own_bytes = 2 * MIB;
    assert_eq!(filled.measured(), MeasuredMemory::Exactly(27_262_976));
    let one_of_two = report(
        vec![plan(intake.clone(), &["a"])],
        vec![(
            "a",
            reported(
                MeasuredMemory::AtLeast(24 * MIB),
                vec![row(&intake, with_queue(unknown()))],
            ),
        )],
    );
    assert_eq!(host_total(&one_of_two), MeasuredMemory::AtLeast(24 * MIB));
}

#[test]
fn a_connectors_buffers_are_listed_by_what_its_entity_declares() {
    let read = |buffer: &crate::DeclaredBuffer, bytes| BufferReading {
        bytes,
        owners: BufferOwners::Independent {
            kind: buffer.owner,
            count: None,
        },
        limits: Vec::new(),
    };
    let nothing = |buffer: &crate::DeclaredBuffer| read(buffer, 0);
    let pulsar = BufferMemory::of_ingestor(
        IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic),
        nothing,
    );
    assert!(
        pulsar.contains(&buffer("receive_queue", unknown())),
        "a queue its driver keeps to itself is named with its declared bound: {pulsar:?}"
    );
    assert!(pulsar.iter().all(BufferMemory::is_unknown), "{pulsar:?}");

    let listener = IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener);
    let syslog = BufferMemory::of_ingestor(listener, |buffer| {
        read(
            buffer,
            if buffer.name == SYSLOG_FRAME_ASSEMBLY {
                512
            } else {
                0
            },
        )
    });
    let measured: Vec<_> = syslog
        .iter()
        .filter_map(|buffer| Some((buffer.buffer.as_str(), buffer.measurement.bytes()?)))
        .collect();
    assert_eq!(
        measured,
        [
            (SYSLOG_DATAGRAMS.as_str(), 0),
            (SYSLOG_FRAME_ASSEMBLY.as_str(), 512),
            (SYSLOG_COMPLETED_FRAMES.as_str(), 0),
        ],
        "each buffer is listed once, an empty one as empty, and its connections hold no data"
    );

    // The bytes of an endpoint's requests count with the rest its ingestor holds or belong to the
    // node's listener, so nothing about them is missing and none has a size of its own.
    let endpoint = IngestorEntityKind::Http(HttpIngestorEntity::Endpoint);
    let endpoint = BufferMemory::of_ingestor(endpoint, nothing);
    assert!(!endpoint.is_empty());
    assert!(
        endpoint
            .iter()
            .all(|buffer| { !buffer.is_unknown() && buffer.measurement.bytes().is_none() })
    );

    let otel =
        BufferMemory::of_emitter(EmitterEntityKind::Otel(OtelEmitterEntity::Logs), |buffer| {
            read(
                buffer,
                if buffer.name == OTEL_EXPORT_REQUEST {
                    7
                } else {
                    0
                },
            )
        });
    let request = &otel[0];
    assert_eq!(
        (request.connector.as_str(), request.entity.as_str()),
        ("OTEL", "LOGS")
    );
    assert_eq!(
        request.measurement,
        BufferMeasurement::Measured { bytes: 7 }
    );
}

#[test]
fn message_limits_leave_the_measured_subtotal_alone() {
    let mut queue = buffer("receive_queue", unknown());
    queue.owners = BufferOwners::Independent {
        kind: crate::BufferOwner::TopicPartitionConsumer,
        count: Some(1),
    };
    queue.limits.push(crate::BufferLimit {
        amount: 1000,
        unit: crate::BufferLimitUnit::Messages,
        scope: crate::BufferLimitScope::PerOwner,
    });
    let receiver = NodeHoldings {
        buffers: vec![queue],
        ..NodeHoldings::NOTHING
    };
    let mut combined = NodeHoldings {
        shared_bytes: 24 * MIB,
        ..receiver.clone()
    };
    combined.absorb(&receiver);
    assert_eq!(combined.buffers[0].owners.count(), Some(2));
    assert_eq!(
        combined.buffers[0].limits[0].unit,
        crate::BufferLimitUnit::Messages
    );
    assert_eq!(combined.measured(), MeasuredMemory::AtLeast(24 * MIB));
    combined.buffers[0].limits[0].amount = 2000;
    assert_eq!(combined.measured(), MeasuredMemory::AtLeast(24 * MIB));
}

#[test]
fn a_shared_pool_causes_one_measurement_gap_on_each_physical_server() {
    let pool = BufferMemory {
        connector: "POSTGRES".to_owned(),
        entity: "TABLE".to_owned(),
        buffer: "connection_pool".to_owned(),
        measurement: BufferMeasurement::Unknown,
        bound: "set by POOL SIZE MAX".to_owned(),
        owners: BufferOwners::SharedClient {
            client: crate::ClientName::parse("orders_db").expect("the test client name is valid"),
            pools: Some(1),
        },
        limits: vec![crate::BufferLimit {
            amount: 2,
            unit: crate::BufferLimitUnit::Connections,
            scope: crate::BufferLimitScope::PerOwner,
        }],
    };
    let use_pool = |emitter, pool| {
        row(
            &node(ModelKind::Emitter, emitter),
            NodeHoldings {
                buffers: vec![pool],
                ..NodeHoldings::NOTHING
            },
        )
    };
    let both_servers = report(
        Vec::new(),
        vec![
            (
                "a",
                reported(
                    MeasuredMemory::AtLeast(0),
                    vec![
                        use_pool("first", pool.clone()),
                        use_pool("second", pool.clone()),
                    ],
                ),
            ),
            (
                "b",
                reported(MeasuredMemory::AtLeast(0), vec![use_pool("first", pool)]),
            ),
        ],
    );
    assert!(both_servers.total_text().contains("2 buffers not measured"));
    assert_eq!(host_total(&both_servers), MeasuredMemory::AtLeast(0));
}

#[test]
fn units_of_one_node_show_a_limit_and_a_buffer_once() {
    let used = |copies, used_bytes, fullest_bytes| LimitedUse {
        resource: LimitedResource::WindowState,
        limit_bytes: 4 * MIB,
        copies,
        used_bytes,
        fullest_bytes,
    };
    let unit = |limited, measurement| NodeHoldings {
        own_bytes: MIB,
        shared_bytes: 2 * MIB,
        limited: vec![limited],
        buffers: vec![buffer("receive_queue", measurement)],
    };
    let mut node = unit(
        used(3, 3 * MIB, 2 * MIB),
        BufferMeasurement::Measured { bytes: 5 },
    );
    node.absorb(&unit(
        used(1, MIB, MIB),
        BufferMeasurement::Measured { bytes: 7 },
    ));
    assert_eq!(
        node,
        NodeHoldings {
            own_bytes: 2 * MIB,
            shared_bytes: 4 * MIB,
            limited: vec![used(4, 4 * MIB, 2 * MIB)],
            buffers: vec![buffer(
                "receive_queue",
                BufferMeasurement::Measured { bytes: 12 }
            )],
        }
    );
    // A limit the unit before had not is put in order among the others.
    let guest = |resource| LimitedUse {
        resource,
        ..used(1, 0, 0)
    };
    let mut limited = NodeHoldings {
        limited: vec![guest(LimitedResource::GuestMemory)],
        ..NodeHoldings::NOTHING
    };
    limited.absorb(&NodeHoldings {
        limited: vec![
            guest(LimitedResource::WindowState),
            guest(LimitedResource::GuestTables),
        ],
        ..NodeHoldings::NOTHING
    });
    assert_eq!(
        limited.limited,
        vec![
            guest(LimitedResource::WindowState),
            guest(LimitedResource::GuestMemory),
            guest(LimitedResource::GuestTables),
        ]
    );
    // One unit that measures its buffer does not stand in for another that cannot.
    node.absorb(&unit(used(1, 0, 0), unknown()));
    assert_eq!(node.buffers, vec![buffer("receive_queue", unknown())]);
    node.absorb(&unit(
        used(1, 0, 0),
        BufferMeasurement::Measured { bytes: 1 },
    ));
    assert_eq!(node.buffers, vec![buffer("receive_queue", unknown())]);
}

#[test]
fn units_of_one_graph_node_add_up_in_each_memory_apart() {
    let (score, orders) = (node(ModelKind::Inferencer, "score"), relay("orders"));
    let unit = |node: &NodeRef, partition, memory, bytes| UnitHoldings {
        unit: NodeUnitRef::new(node.clone(), Unit::partition(partition)),
        memory,
        holdings: shared(bytes),
    };
    let memories = vec![
        PhysicalHoldings {
            memory: PhysicalMemoryId::HostRam,
            measured: MeasuredMemory::Exactly(4 * MIB),
        },
        PhysicalHoldings {
            memory: gpu(1),
            measured: MeasuredMemory::Exactly(5 * MIB),
        },
    ];
    let units = DomainUnitHoldings {
        memories: memories.clone(),
        units: vec![
            unit(&score, 0, PhysicalMemoryId::HostRam, MIB),
            unit(&score, 0, gpu(1), 2 * MIB),
            unit(&orders, 0, PhysicalMemoryId::HostRam, 0),
            unit(&score, 1, PhysicalMemoryId::HostRam, 3 * MIB),
            unit(&score, 1, gpu(1), 3 * MIB),
        ],
    };
    assert!(!units.is_absent());
    let on = |node: &NodeRef, memory, bytes| GraphNodeHoldings {
        node: node.clone(),
        memory,
        holdings: shared(bytes),
    };
    assert_eq!(
        units.by_graph_node(),
        DomainHoldings {
            memories,
            nodes: vec![
                on(&score, PhysicalMemoryId::HostRam, 4 * MIB),
                on(&score, gpu(1), 5 * MIB),
                on(&orders, PhysicalMemoryId::HostRam, 0),
            ],
        },
        "a unit that holds nothing still names its graph node"
    );
}

#[test]
fn a_domain_is_absent_from_a_server_only_without_a_unit_and_without_a_byte() {
    let holdings = |measured, units| DomainUnitHoldings {
        memories: vec![PhysicalHoldings {
            memory: PhysicalMemoryId::HostRam,
            measured,
        }],
        units,
    };
    assert!(holdings(MeasuredMemory::NOTHING, Vec::new()).is_absent());
    assert!(!holdings(MeasuredMemory::Exactly(1), Vec::new()).is_absent());
    let idle = UnitHoldings {
        unit: NodeUnitRef::new(relay("orders"), Unit::SINGLE),
        memory: PhysicalMemoryId::HostRam,
        holdings: NodeHoldings::NOTHING,
    };
    assert!(!holdings(MeasuredMemory::NOTHING, vec![idle]).is_absent());
}

#[test]
fn distinct_devices_stay_apart_and_a_device_on_the_servers_ram_adds_none() {
    let score = node(ModelKind::Inferencer, "score");
    let on = |memory, bytes| GraphNodeHoldings {
        node: score.clone(),
        memory,
        holdings: shared(bytes),
    };
    // A card without memory of its own uses the RAM, so what it holds is in the RAM's row.
    let ServerDomainMemory::Reported {
        node: reading,
        holdings: _,
    } = reported(MeasuredMemory::NOTHING, Vec::new())
    else {
        panic!("the helper reports");
    };
    let memory = report(
        vec![plan(score.clone(), &["a"])],
        vec![(
            "a",
            ServerDomainMemory::Reported {
                node: reading,
                holdings: DomainHoldings {
                    memories: vec![
                        PhysicalHoldings {
                            memory: PhysicalMemoryId::HostRam,
                            measured: MeasuredMemory::Exactly(3 * MIB),
                        },
                        PhysicalHoldings {
                            memory: gpu(1),
                            measured: MeasuredMemory::Exactly(5 * MIB),
                        },
                        PhysicalHoldings {
                            memory: gpu(2),
                            measured: MeasuredMemory::AtLeast(7 * MIB),
                        },
                    ],
                    nodes: vec![
                        on(PhysicalMemoryId::HostRam, 3 * MIB),
                        on(gpu(1), 5 * MIB),
                        on(gpu(2), 7 * MIB),
                    ],
                },
            },
        )],
    );
    assert_eq!(
        memory.totals(),
        BTreeMap::from([
            (PhysicalMemoryClass::Host, MeasuredMemory::Exactly(3 * MIB)),
            (PhysicalMemoryClass::Gpu, MeasuredMemory::AtLeast(12 * MIB)),
        ])
    );
    let nodes = memory.graph_nodes();
    let HeldOnServer::Reported(rows) = &nodes[0].servers[&server("a")].held else {
        panic!("the server answered");
    };
    assert_eq!(rows.len(), 3, "each device keeps a row of its own");
    assert_eq!(
        nodes[0].totals(),
        BTreeMap::from([
            (PhysicalMemoryClass::Host, MeasuredMemory::Exactly(3 * MIB)),
            (PhysicalMemoryClass::Gpu, MeasuredMemory::Exactly(12 * MIB)),
        ])
    );
    let held = nodes[0].held().expect("the server answered");
    assert_eq!(held[&PhysicalMemoryClass::Gpu].shared_bytes, 12 * MIB);
    assert_eq!(held[&PhysicalMemoryClass::Host].shared_bytes, 3 * MIB);
}

/// A server that answered without naming the node holds nothing for it. When none answered, nothing
/// is known, and a total must not read as a measured zero.
#[test]
fn a_node_nobody_holds_anything_for_has_a_total_all_the_same() {
    let orders = relay("orders");
    let total_with = |on_a| {
        let memory = report(vec![plan(orders.clone(), &["a"])], vec![("a", on_a)]);
        let totals = memory.graph_nodes()[0].totals();
        assert_eq!(totals.len(), 1);
        totals[&PhysicalMemoryClass::Host]
    };
    let answered = reported(MeasuredMemory::NOTHING, Vec::new());
    assert_eq!(total_with(answered), MeasuredMemory::Exactly(0));
    assert_eq!(total_with(unavailable()), MeasuredMemory::AtLeast(0));
}

/// Every server answered and none of them runs the node, so nothing about it is missing.
#[test]
fn a_node_that_no_server_runs_holds_nothing() {
    let orders = relay("orders");
    let memory = report(
        vec![plan(orders, &[])],
        vec![("a", reported(MeasuredMemory::NOTHING, Vec::new()))],
    );
    let nodes = memory.graph_nodes();
    assert_eq!(nodes[0].servers, BTreeMap::new());
    assert_eq!(nodes[0].held(), Some(BTreeMap::new()));
    assert!(!nodes[0].has_unknown_server());
    assert_eq!(
        nodes[0].totals(),
        BTreeMap::from([(PhysicalMemoryClass::Host, MeasuredMemory::NOTHING)])
    );
}

/// A plan names no server that only keeps a replica, whose rows are missing all the same.
#[test]
fn a_replica_whose_server_gave_no_answer_leaves_a_part() {
    let (orders, totals) = (relay("orders"), relay("totals"));
    let on_a = || {
        reported(
            MeasuredMemory::Exactly(24 * MIB),
            vec![row(&orders, shared(24 * MIB))],
        )
    };
    let memory = report(
        vec![plan(orders.clone(), &["a"]), plan(totals.clone(), &["a"])],
        vec![
            ("a", on_a()),
            ("b", replica_unavailable(std::slice::from_ref(&orders))),
        ],
    );
    assert_eq!(host_total(&memory), MeasuredMemory::AtLeast(24 * MIB));
    let nodes = memory.graph_nodes();
    let on_b = &nodes[0].servers[&server("b")];
    assert_eq!(on_b.held, HeldOnServer::NotKnown);
    assert_eq!(on_b.planned, None, "the plan leaves replicas out");
    assert!(nodes[0].has_unknown_server());
    assert_eq!(
        nodes[0].totals(),
        BTreeMap::from([(PhysicalMemoryClass::Host, MeasuredMemory::AtLeast(24 * MIB))])
    );
    // Nothing of the other relay is on that server.
    assert!(!nodes[1].has_unknown_server());
    assert_eq!(Vec::from_iter(nodes[1].servers.keys()), [&&server("a")]);

    // A server that runs one unit of a relay and keeps the replica of another stands there once,
    // with its plan.
    let both = report(
        vec![plan(orders.clone(), &["a", "b"])],
        vec![
            ("a", on_a()),
            ("b", replica_unavailable(std::slice::from_ref(&orders))),
        ],
    );
    let nodes = both.graph_nodes();
    assert_eq!(nodes[0].servers.len(), 2);
    let on_b = &nodes[0].servers[&server("b")];
    assert_eq!(on_b.held, HeldOnServer::NotKnown);
    assert_eq!(on_b.planned, Some(PlannedMemory::Exactly(MIB)));
}

#[test]
fn what_is_held_without_a_plan_is_shown_too() {
    let orders = relay("orders");
    let by_tenant = node(ModelKind::Parametrizer, "by_tenant");
    let memory = report(
        vec![plan(orders.clone(), &["a"])],
        vec![
            (
                "a",
                reported(
                    MeasuredMemory::Exactly(MIB),
                    vec![row(&by_tenant, shared(MIB))],
                ),
            ),
            // The relay has moved away from this server, which still holds something for it.
            (
                "b",
                reported(
                    MeasuredMemory::Exactly(2 * MIB),
                    vec![row(&orders, shared(2 * MIB))],
                ),
            ),
        ],
    );
    let nodes = memory.graph_nodes();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0].node, &orders);
    assert_eq!(
        nodes[0].servers[&server("a")].held,
        HeldOnServer::Reported(Vec::new()),
        "the server that runs the relay answered and holds nothing for it"
    );
    let moved_from = &nodes[0].servers[&server("b")];
    assert_eq!(moved_from.planned, None);
    assert!(matches!(&moved_from.held, HeldOnServer::Reported(rows) if rows.len() == 1));
    assert_eq!(nodes[1].node, &by_tenant);
    assert_eq!(nodes[1].plan, None);
    assert_eq!(host_total(&memory), MeasuredMemory::Exactly(3 * MIB));
}

#[test]
fn what_is_planned_adds_up_on_each_server_the_plan_names() {
    let memory = report(
        vec![
            plan(relay("left"), &["a", "b"]),
            plan(relay("right"), &["b"]),
        ],
        // This one runs no part of the graph now and still holds something for it.
        vec![("c", reported(MeasuredMemory::Exactly(1), Vec::new()))],
    );
    assert_eq!(
        memory.planned_on_servers(),
        BTreeMap::from([
            (&server("a"), PlannedMemory::Exactly(MIB)),
            (&server("b"), PlannedMemory::Exactly(2 * MIB)),
        ])
    );
}

#[test]
fn without_a_server_that_holds_anything_the_total_is_a_measured_zero() {
    let memory = report(Vec::new(), Vec::new());
    assert_eq!(host_total(&memory), MeasuredMemory::NOTHING);
    let empty = report(
        Vec::new(),
        vec![("a", reported(MeasuredMemory::NOTHING, Vec::new()))],
    );
    let ServerDomainMemory::Reported { node: _, holdings } = &empty.servers[&server("a")] else {
        panic!("the server answered");
    };
    assert_eq!(holdings, &DomainHoldings::nothing());
    assert_eq!(host_total(&empty), MeasuredMemory::NOTHING);
    assert!(!host_total(&empty).is_partial());
}

#[test]
fn a_report_adds_up_until_its_figures_pass_64_bits() {
    let holdings = |used_bytes, buffered| NodeHoldings {
        own_bytes: 1,
        shared_bytes: 2,
        limited: vec![LimitedUse {
            resource: LimitedResource::GuestMemory,
            // Nothing adds a limit or a fullest copy to another one.
            limit_bytes: u64::MAX,
            copies: 3,
            used_bytes,
            fullest_bytes: u64::MAX,
        }],
        buffers: vec![
            buffer("receive_queue", unknown()),
            buffer(
                "receive_frame",
                BufferMeasurement::Measured { bytes: buffered },
            ),
        ],
    };
    let of_two_servers = |used_bytes, buffered| {
        report(
            Vec::new(),
            vec![
                (
                    "a",
                    reported(
                        MeasuredMemory::AtLeast(4),
                        vec![row(&relay("orders"), holdings(5, buffered))],
                    ),
                ),
                (
                    "b",
                    reported(
                        MeasuredMemory::Exactly(4),
                        vec![row(&relay("orders"), holdings(used_bytes, 7))],
                    ),
                ),
                ("c", unavailable()),
            ],
        )
    };
    // Server a: 4 + 1 + 2 + 3 + 5 + 6, server b: 4 + 1 + 2 + 3 + 7 and what is left to the limit.
    let rest = u64::MAX - 21 - 17;
    assert!(of_two_servers(rest, 6).adds_up());
    assert!(!of_two_servers(rest, 7).adds_up());
    assert!(!of_two_servers(rest + 1, 6).adds_up());
    assert!(report(Vec::new(), Vec::new()).adds_up());
}

/// One server's nonsense does not keep the figures of the others out.
#[test]
fn a_sum_leaves_out_what_does_not_fit_and_goes_on() {
    let held = |bytes| DomainHoldings {
        memories: vec![PhysicalHoldings {
            memory: PhysicalMemoryId::HostRam,
            measured: MeasuredMemory::Exactly(bytes),
        }],
        nodes: Vec::new(),
    };
    let mut sum = MeasuredSum::default();
    assert!(sum.admits(&held(8 * MIB)));
    assert!(!sum.admits(&held(u64::MAX)));
    assert!(sum.admits(&held(u64::MAX - 8 * MIB)));
    assert!(!sum.admits(&held(1)));
    assert!(sum.admits(&held(0)));
}
