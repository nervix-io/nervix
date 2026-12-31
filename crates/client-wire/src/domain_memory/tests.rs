//! Examples, whole-value properties and refusals of the report on a domain's memory.
//!
//! Layer: test harness.
//! - **Owns.** Round trips of reports that hold every variant of theirs, and the current decoder
//!   refusals.
//! - **Depends on.** Production codecs, current tables and bounded report generation.
//! - **Must not know.** How a server measures what it holds, which servers are asked, or how a
//!   report is worded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the domain memory report boundary")
)]

use std::{collections::BTreeMap, num::NonZeroU64};

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{ModelKind, ModelName, NodeRef};

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody, ReplyDelivery, ServerFrame, ServerMessage, SessionLimits,
    VerifiedFrame,
    memory_plan::tests::assessment_example,
    node_inspection::tests::{example_reading, example_reading_of_data_alone},
    tests::{
        fixtures::{decode_error, name, non_zero, request, round_trip_reply},
        samples::command_outcome,
    },
};

const MIB: u64 = 1 << 20;

const GPU: &str = "GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77";

fn node(kind: ModelKind, raw: &str) -> NodeRef {
    NodeRef::new(kind, name::<ModelName>(raw))
}

fn gpu() -> GpuUuid {
    GpuUuid::parse(GPU).assured("the example holds a GPU identifier")
}

fn row(node: NodeRef, memory: PhysicalMemoryId, holdings: NodeHoldings) -> GraphNodeHoldings {
    GraphNodeHoldings {
        node,
        memory,
        holdings,
    }
}

fn buffer(
    connector: &str,
    entity: &str,
    raw: &str,
    measurement: BufferMeasurement,
) -> BufferMemory {
    BufferMemory {
        connector: connector.to_owned(),
        entity: entity.to_owned(),
        buffer: raw.to_owned(),
        measurement,
        bound: "declared by the connector".to_owned(),
        owners: nervix_models::BufferOwners::Independent {
            kind: nervix_models::BufferOwner::Instance,
            count: Some(1),
        },
        limits: Vec::new(),
    }
}

/// What a server holds that runs a part of every kind the report tells apart: an emitter whose
/// buffer is measured and empty, an inferencer on the server's RAM and two devices, an ingestor
/// with a queue nobody measures, a relay that only shares, and three kinds of limited state.
fn example_holdings() -> DomainHoldings {
    let instance = PhysicalMemoryId::GpuInstance {
        gpu: gpu(),
        instance: 1,
    };
    let limited = |resource, limit_bytes, copies, used_bytes, fullest_bytes| LimitedUse {
        resource,
        limit_bytes,
        copies,
        used_bytes,
        fullest_bytes,
    };
    let fraud = || node(ModelKind::Inferencer, "fraud");
    DomainHoldings {
        memories: vec![
            PhysicalHoldings {
                memory: PhysicalMemoryId::HostRam,
                measured: MeasuredMemory::AtLeast(24 * MIB),
            },
            PhysicalHoldings {
                memory: PhysicalMemoryId::Gpu(gpu()),
                measured: MeasuredMemory::Exactly(5 * MIB),
            },
            PhysicalHoldings {
                memory: instance,
                measured: MeasuredMemory::NOTHING,
            },
        ],
        nodes: vec![
            row(
                node(ModelKind::Emitter, "notify"),
                PhysicalMemoryId::HostRam,
                NodeHoldings {
                    buffers: vec![buffer(
                        "HTTP",
                        "REQUEST",
                        "response_body",
                        BufferMeasurement::Measured { bytes: 0 },
                    )],
                    ..NodeHoldings::NOTHING
                },
            ),
            row(
                fraud(),
                PhysicalMemoryId::HostRam,
                NodeHoldings {
                    own_bytes: 12,
                    limited: vec![limited(LimitedResource::CarriedState, 4, 3, 12, 4)],
                    ..NodeHoldings::NOTHING
                },
            ),
            row(
                fraud(),
                PhysicalMemoryId::Gpu(gpu()),
                NodeHoldings {
                    own_bytes: 5 * MIB,
                    ..NodeHoldings::NOTHING
                },
            ),
            row(fraud(), instance, NodeHoldings::NOTHING),
            row(
                node(ModelKind::Ingestor, "events_in"),
                PhysicalMemoryId::HostRam,
                NodeHoldings {
                    own_bytes: 70,
                    shared_bytes: 2,
                    limited: Vec::new(),
                    buffers: vec![
                        BufferMemory {
                            connector: "PULSAR".to_owned(),
                            entity: "TOPIC".to_owned(),
                            buffer: "receive_queue".to_owned(),
                            measurement: BufferMeasurement::Unknown,
                            bound: "driver default, a receiver queue of 1000 messages".to_owned(),
                            owners: nervix_models::BufferOwners::Independent {
                                kind: nervix_models::BufferOwner::TopicPartitionConsumer,
                                count: Some(2),
                            },
                            limits: vec![nervix_models::BufferLimit {
                                amount: 1000,
                                unit: nervix_models::BufferLimitUnit::Messages,
                                scope: nervix_models::BufferLimitScope::PerOwner,
                            }],
                        },
                        buffer(
                            "PULSAR",
                            "TOPIC",
                            "receive_frame",
                            BufferMeasurement::Measured { bytes: 70 },
                        ),
                    ],
                },
            ),
            row(
                node(ModelKind::Relay, "orders"),
                PhysicalMemoryId::HostRam,
                NodeHoldings {
                    shared_bytes: 24 * MIB,
                    ..NodeHoldings::NOTHING
                },
            ),
            row(
                node(ModelKind::WasmProcessor, "guest"),
                PhysicalMemoryId::HostRam,
                NodeHoldings {
                    limited: vec![
                        limited(LimitedResource::GuestMemory, u64::MAX, 0, 0, 0),
                        limited(LimitedResource::GuestTables, 80, 1, 16, 16),
                    ],
                    ..NodeHoldings::NOTHING
                },
            ),
            row(
                node(ModelKind::WindowProcessor, "per_minute"),
                PhysicalMemoryId::HostRam,
                NodeHoldings {
                    own_bytes: 3 * MIB,
                    shared_bytes: MIB,
                    limited: vec![limited(
                        LimitedResource::WindowState,
                        4 * MIB,
                        2,
                        3 * MIB,
                        2 * MIB,
                    )],
                    buffers: Vec::new(),
                },
            ),
        ],
    }
}

/// A report that holds every variant of its parts: plans of every kind, branches that every server
/// counted, that nobody could count for each of the reasons, and that don't run, and a server with
/// a part of the graph, one with nothing of it and one that gave no answer.
pub(crate) fn example() -> DomainMemory {
    let assessment = assessment_example();
    let uncounted = |because, partitions| UncountedPartitions {
        because,
        partitions,
    };
    let running = |counted, uncounted| LiveBranchCount::Running { counted, uncounted };
    DomainMemory {
        plans: assessment
            .nodes
            .into_iter()
            .map(|assessed| assessed.plan)
            .collect(),
        crowded: assessment.crowded,
        branches: vec![
            LiveBranches {
                parametrizer: name("by_device"),
                max_branches: NonZeroU64::MIN,
                count: LiveBranchCount::Stopped,
            },
            LiveBranches {
                parametrizer: name("by_region"),
                max_branches: NonZeroU64::MAX,
                count: running(0, Vec::new()),
            },
            LiveBranches {
                parametrizer: name("by_tenant"),
                max_branches: non_zero(3000),
                count: running(
                    u64::MAX,
                    vec![
                        uncounted(Uncounted::WithoutServer, NonZeroU64::MAX),
                        uncounted(
                            Uncounted::Unanswered {
                                server: name("node-3"),
                                reason: "the node is not live".to_owned(),
                            },
                            non_zero(2),
                        ),
                        uncounted(
                            Uncounted::NotInstalled {
                                server: name("node-2"),
                            },
                            NonZeroU64::MIN,
                        ),
                    ],
                ),
            },
        ],
        servers: BTreeMap::from([
            (
                name("node-1"),
                ServerDomainMemory::Reported {
                    node: example_reading(),
                    holdings: example_holdings(),
                },
            ),
            (
                name("node-2"),
                ServerDomainMemory::Reported {
                    node: example_reading_of_data_alone(),
                    holdings: DomainHoldings::nothing(),
                },
            ),
            (
                name("node-3"),
                ServerDomainMemory::Unavailable {
                    reason: "the node is not live".to_owned(),
                    replicas: BTreeSet::from([
                        node(ModelKind::Relay, "orders"),
                        node(ModelKind::Relay, "totals"),
                    ]),
                },
            ),
        ]),
    }
}

/// A report on a domain without plans or parametrizers.
fn report(servers: BTreeMap<ClusterNodeName, ServerDomainMemory>) -> DomainMemory {
    DomainMemory {
        plans: Vec::new(),
        crowded: Vec::new(),
        branches: Vec::new(),
        servers,
    }
}

fn reply(memory: DomainMemory) -> Reply {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.domain_memory = Some(Box::new(memory));
    Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    }
}

fn round_trip(memory: DomainMemory) {
    let reply = reply(memory);
    assert_eq!(round_trip_reply(&reply), reply);
}

/// What the decoder makes of a report that a server never sends, but that its types allow.
fn decode_encoded(memory: &DomainMemory) -> Result<DomainMemory, Report<WireDecodeError>> {
    let limits = SessionLimits::DEFAULT;
    let mut encoder = Encoder::new(limits.frame_bytes(), &limits);
    let table =
        encode_domain_memory(&mut encoder, memory).assured("the report fits the default limits");
    encoder.fbb().finish(table, None);
    let table = flatbuffers::root::<wire::DomainMemory<'_>>(encoder.fbb().finished_data())
        .assured("an encoded report verifies");
    decode_domain_memory(Decoder::new(&limits), table)
}

#[test]
fn a_report_keeps_every_plan_branch_count_and_server() {
    round_trip(example());
    round_trip(report(BTreeMap::new()));
}

#[test]
fn figures_that_pass_64_bits_together_are_refused() {
    let with = |change: &dyn Fn(&mut DomainHoldings)| {
        let mut holdings = DomainHoldings {
            memories: vec![PhysicalHoldings {
                memory: PhysicalMemoryId::HostRam,
                measured: MeasuredMemory::NOTHING,
            }],
            nodes: vec![row(
                node(ModelKind::Relay, "orders"),
                PhysicalMemoryId::HostRam,
                NodeHoldings {
                    limited: vec![LimitedUse {
                        resource: LimitedResource::WindowState,
                        // Neither of these is ever added to another one.
                        limit_bytes: u64::MAX,
                        copies: 0,
                        used_bytes: 0,
                        fullest_bytes: u64::MAX,
                    }],
                    buffers: vec![buffer(
                        "SYSLOG",
                        "LISTENER",
                        "datagrams",
                        BufferMeasurement::Measured { bytes: 0 },
                    )],
                    ..NodeHoldings::NOTHING
                },
            )],
        };
        change(&mut holdings);
        let reported = |holdings| ServerDomainMemory::Reported {
            node: example_reading_of_data_alone(),
            holdings,
        };
        let mut most = DomainHoldings::nothing();
        most.nodes = vec![row(
            node(ModelKind::Relay, "orders"),
            PhysicalMemoryId::HostRam,
            NodeHoldings {
                own_bytes: u64::MAX,
                ..NodeHoldings::NOTHING
            },
        )];
        let memory = report(BTreeMap::from([
            (name("node-1"), reported(holdings)),
            (name("node-2"), reported(most)),
        ]));
        (decode_encoded(&memory), memory)
    };
    let (decoded, memory) = with(&|_| {});
    assert_eq!(
        decoded.assured("figures that reach the last 64-bit number add up"),
        memory
    );
    let changes: [&dyn Fn(&mut DomainHoldings); 8] = [
        &|held| held.memories[0].measured = MeasuredMemory::Exactly(1),
        &|held| held.memories[0].measured = MeasuredMemory::AtLeast(1),
        &|held| held.nodes[0].holdings.own_bytes = 1,
        &|held| held.nodes[0].holdings.shared_bytes = 1,
        &|held| held.nodes[0].holdings.limited[0].copies = 1,
        &|held| held.nodes[0].holdings.limited[0].used_bytes = 1,
        &|held| {
            held.nodes[0].holdings.buffers[0].measurement =
                BufferMeasurement::Measured { bytes: 1 };
        },
        &|held| {
            let buffers = &mut held.nodes[0].holdings.buffers;
            let mut more = buffers[0].clone();
            more.buffer = "receive_frame".to_owned();
            more.owners = BufferOwners::Independent {
                kind: BufferOwner::Instance,
                count: Some(u64::MAX),
            };
            buffers.push(more);
        },
    ];
    for (position, change) in changes.into_iter().enumerate() {
        let (decoded, _) = with(change);
        assert_eq!(
            decode_error(decoded),
            WireDecodeError::InvalidValue {
                field: "DomainMemory.servers",
                kind: "report of measured memory",
            },
            "change {position}"
        );
    }
}

/// The example with its lists in another order, or with an entry twice.
#[test]
fn a_list_out_of_its_order_is_refused() {
    fn holdings(memory: &mut DomainMemory) -> &mut DomainHoldings {
        match memory.servers.get_mut(&name::<ClusterNodeName>("node-1")) {
            Some(ServerDomainMemory::Reported { node: _, holdings }) => holdings,
            other => panic!("the example's first server answered, not {other:?}"),
        }
    }
    fn uncounted(memory: &mut DomainMemory) -> &mut Vec<UncountedPartitions> {
        match &mut memory.branches[2].count {
            LiveBranchCount::Running {
                counted: _,
                uncounted,
            } => uncounted,
            LiveBranchCount::Stopped => panic!("the example's last parametrizer has branches"),
        }
    }
    /// The limits of the example's WASM processor.
    fn limited(memory: &mut DomainMemory) -> &mut Vec<LimitedUse> {
        &mut holdings(memory).nodes[6].holdings.limited
    }
    fn twice<T: Clone>(entries: &mut Vec<T>) {
        entries.insert(0, entries[0].clone());
    }
    struct Case {
        field: &'static str,
        change: fn(&mut DomainMemory),
    }
    let cases = [
        Case {
            field: "DomainMemory.plans",
            change: |memory| twice(&mut memory.plans),
        },
        Case {
            field: "DomainMemory.branches",
            change: |memory| twice(&mut memory.branches),
        },
        Case {
            field: "DomainMemory.branches",
            change: |memory| memory.branches.reverse(),
        },
        Case {
            field: "CountedBranches.uncounted",
            change: |memory| twice(uncounted(memory)),
        },
        Case {
            field: "CountedBranches.uncounted",
            change: |memory| uncounted(memory).reverse(),
        },
        Case {
            field: "DomainHoldings.memories",
            change: |memory| twice(&mut holdings(memory).memories),
        },
        Case {
            field: "DomainHoldings.memories",
            change: |memory| holdings(memory).memories.reverse(),
        },
        Case {
            field: "DomainHoldings.nodes",
            change: |memory| twice(&mut holdings(memory).nodes),
        },
        // The same graph node with its memories in another order.
        Case {
            field: "DomainHoldings.nodes",
            change: |memory| holdings(memory).nodes.swap(1, 2),
        },
        Case {
            field: "GraphNodeHoldings.limited",
            change: |memory| twice(limited(memory)),
        },
        Case {
            field: "GraphNodeHoldings.limited",
            change: |memory| limited(memory).reverse(),
        },
    ];
    for (position, Case { field, change }) in cases.into_iter().enumerate() {
        let mut memory = example();
        change(&mut memory);
        assert_eq!(
            decode_error(decode_encoded(&memory)),
            WireDecodeError::NonCanonicalSet { field },
            "case {position}"
        );
    }
}

/// A report exactly as its tables carry it, so that it can hold what a typed one cannot.
#[derive(Debug, Clone, Copy)]
struct RawReport<'a> {
    max_branches: u64,
    count: wire::LiveBranchCount,
    because: wire::UncountedReason,
    partitions: u64,
    servers: &'a [&'a str],
    answer: wire::ServerDomainMemory,
    memory: wire::PhysicalMemory,
    gpu: &'a str,
    resource: Option<wire::LimitedResource>,
    measurement: wire::BufferMeasurement,
}

/// A report the decoder takes, for a case to change one thing of.
const VALID: RawReport<'static> = RawReport {
    max_branches: 1,
    count: wire::LiveBranchCount::CountedBranches,
    because: wire::UncountedReason::PartitionWithoutServer,
    partitions: 1,
    servers: &["node-1", "node-2"],
    answer: wire::ServerDomainMemory::DomainHoldings,
    memory: wire::PhysicalMemory::WholeGpuMemory,
    gpu: GPU,
    resource: Some(wire::LimitedResource::WindowState),
    measurement: wire::BufferMeasurement::MeasuredBuffer,
};

impl RawReport<'_> {
    fn branches<'fbb>(self, encoder: &mut Encoder<'fbb>) -> WIPOffset<wire::LiveBranches<'fbb>> {
        let because = wire::PartitionWithoutServer::create(
            encoder.fbb(),
            &wire::PartitionWithoutServerArgs {},
        );
        let uncounted = wire::UncountedPartitions::create(
            encoder.fbb(),
            &wire::UncountedPartitionsArgs {
                because_type: self.because,
                because: Some(because.as_union_value()),
                partitions: self.partitions,
            },
        );
        let uncounted = encoder.fbb().create_vector(&[uncounted]);
        let count = wire::CountedBranches::create(
            encoder.fbb(),
            &wire::CountedBranchesArgs {
                counted: 1,
                uncounted: Some(uncounted),
            },
        );
        let parametrizer = encoder.fbb().create_string("by_tenant");
        wire::LiveBranches::create(
            encoder.fbb(),
            &wire::LiveBranchesArgs {
                parametrizer: Some(parametrizer),
                max_branches: self.max_branches,
                count_type: self.count,
                count: Some(count.as_union_value()),
            },
        )
    }

    fn graph_node<'fbb>(
        self,
        encoder: &mut Encoder<'fbb>,
    ) -> WIPOffset<wire::GraphNodeHoldings<'fbb>> {
        let node = encode_node_ref(encoder, &node(ModelKind::WindowProcessor, "per_minute"))
            .assured("a short name fits the default limits");
        let gpu = encoder.fbb().create_string(self.gpu);
        let memory = match self.memory {
            wire::PhysicalMemory::GpuInstanceMemory => wire::GpuInstanceMemory::create(
                encoder.fbb(),
                &wire::GpuInstanceMemoryArgs {
                    gpu: Some(gpu),
                    instance: 1,
                },
            )
            .as_union_value(),
            // An undeclared kind carries the table of a declared one.
            _ => wire::WholeGpuMemory::create(
                encoder.fbb(),
                &wire::WholeGpuMemoryArgs { gpu: Some(gpu) },
            )
            .as_union_value(),
        };
        let limited = wire::LimitedUse::create(
            encoder.fbb(),
            &wire::LimitedUseArgs {
                resource: self.resource,
                limit_bytes: 1,
                copies: 1,
                used_bytes: 1,
                fullest_bytes: 1,
            },
        );
        let limited = encoder.fbb().create_vector(&[limited]);
        let measured =
            wire::MeasuredBuffer::create(encoder.fbb(), &wire::MeasuredBufferArgs { bytes: 1 });
        let word = encoder.fbb().create_string("word");
        let limits = encoder
            .fbb()
            .create_vector::<flatbuffers::WIPOffset<wire::BufferLimit<'_>>>(&[]);
        let buffer = wire::ConnectorBuffer::create(
            encoder.fbb(),
            &wire::ConnectorBufferArgs {
                connector: Some(word),
                entity: Some(word),
                buffer: Some(word),
                measurement_type: self.measurement,
                measurement: Some(measured.as_union_value()),
                bound: Some(word),
                owner: Some(wire::BufferOwner::Instance),
                limits: Some(limits),
                ..wire::ConnectorBufferArgs::default()
            },
        );
        let buffers = encoder.fbb().create_vector(&[buffer]);
        wire::GraphNodeHoldings::create(
            encoder.fbb(),
            &wire::GraphNodeHoldingsArgs {
                node: Some(node),
                memory_type: self.memory,
                memory: Some(memory),
                own_bytes: 1,
                shared_bytes: 1,
                limited: Some(limited),
                buffers: Some(buffers),
            },
        )
    }

    /// What the decoder makes of the report.
    fn decode(self) -> Result<DomainMemory, Report<WireDecodeError>> {
        let limits = SessionLimits::DEFAULT;
        let mut encoder = Encoder::new(limits.frame_bytes(), &limits);
        let branches = self.branches(&mut encoder);
        let branches = encoder.fbb().create_vector(&[branches]);
        let mut servers = Vec::new();
        for server in self.servers {
            let reading = encode_reading(&example_reading_of_data_alone(), &mut encoder)
                .assured("a reading without lines fits the default limits");
            let graph_node = self.graph_node(&mut encoder);
            let nodes = encoder.fbb().create_vector(&[graph_node]);
            let memories = encoder
                .fbb()
                .create_vector::<WIPOffset<wire::PhysicalHoldings<'_>>>(&[]);
            let holdings = wire::DomainHoldings::create(
                encoder.fbb(),
                &wire::DomainHoldingsArgs {
                    node: Some(reading),
                    memories: Some(memories),
                    nodes: Some(nodes),
                },
            );
            let server = encoder.fbb().create_string(server);
            servers.push(wire::DomainMemoryOnServer::create(
                encoder.fbb(),
                &wire::DomainMemoryOnServerArgs {
                    server: Some(server),
                    memory_type: self.answer,
                    memory: Some(holdings.as_union_value()),
                },
            ));
        }
        let servers = encoder.fbb().create_vector(&servers);
        let plans = encoder
            .fbb()
            .create_vector::<WIPOffset<wire::NodeMemoryPlan<'_>>>(&[]);
        let crowded = encoder
            .fbb()
            .create_vector::<WIPOffset<wire::CrowdedParametrizer<'_>>>(&[]);
        let memory = wire::DomainMemory::create(
            encoder.fbb(),
            &wire::DomainMemoryArgs {
                plans: Some(plans),
                crowded: Some(crowded),
                branches: Some(branches),
                servers: Some(servers),
            },
        );
        encoder.fbb().finish(memory, None);
        let table = flatbuffers::root::<wire::DomainMemory<'_>>(encoder.fbb().finished_data())
            .assured("the hand-built report is structurally valid");
        decode_domain_memory(Decoder::new(&limits), table)
    }
}

/// What the decoder makes of a server that gave no answer and keeps a replica of each of `relays`,
/// listed in that order.
fn decode_replicas(relays: [&str; 2]) -> Result<ServerDomainMemory, Report<WireDecodeError>> {
    let limits = SessionLimits::DEFAULT;
    let mut encoder = Encoder::new(limits.frame_bytes(), &limits);
    let replicas = relays.map(|relay| {
        encode_node_ref(&mut encoder, &node(ModelKind::Relay, relay))
            .assured("a relay's reference fits the default limits")
    });
    let replicas = encoder.fbb().create_vector(&replicas);
    let reason = encoder.fbb().create_string("the node is not live");
    let unavailable = wire::DomainHoldingsUnavailable::create(
        encoder.fbb(),
        &wire::DomainHoldingsUnavailableArgs {
            reason: Some(reason),
            replicas: Some(replicas),
        },
    );
    let server = encoder.fbb().create_string("node-1");
    let server = wire::DomainMemoryOnServer::create(
        encoder.fbb(),
        &wire::DomainMemoryOnServerArgs {
            server: Some(server),
            memory_type: wire::ServerDomainMemory::DomainHoldingsUnavailable,
            memory: Some(unavailable.as_union_value()),
        },
    );
    encoder.fbb().finish(server, None);
    let table = flatbuffers::root::<wire::DomainMemoryOnServer<'_>>(encoder.fbb().finished_data())
        .assured("the hand-built server is structurally valid");
    let entry = decode_server(Decoder::new(&limits), table)?;
    Ok(entry.value)
}

#[test]
fn replicas_out_of_their_order_are_refused() {
    let read = decode_replicas(["orders", "totals"]).assured("replicas in their order are read");
    assert_eq!(
        read,
        ServerDomainMemory::Unavailable {
            reason: "the node is not live".to_owned(),
            replicas: BTreeSet::from([
                node(ModelKind::Relay, "orders"),
                node(ModelKind::Relay, "totals"),
            ]),
        }
    );
    for relays in [["totals", "orders"], ["orders", "orders"]] {
        assert_eq!(
            decode_error(decode_replicas(relays)),
            WireDecodeError::NonCanonicalSet {
                field: "DomainHoldingsUnavailable.replicas",
            },
            "{relays:?}"
        );
    }
}

#[test]
fn a_report_that_no_server_can_send_is_refused() {
    assert!(VALID.decode().is_ok());
    let instance = RawReport {
        memory: wire::PhysicalMemory::GpuInstanceMemory,
        ..VALID
    };
    assert!(instance.decode().is_ok());
    let zero = |field| WireDecodeError::ZeroValue { field };
    let unordered = |field| WireDecodeError::NonCanonicalSet { field };
    let variant = |field| WireDecodeError::UnknownUnionVariant {
        field,
        discriminant: 255,
    };
    let no_gpu = |field| WireDecodeError::InvalidValue {
        field,
        kind: "GPU identifier",
    };
    let cases = [
        (
            RawReport {
                max_branches: 0,
                ..VALID
            },
            zero("LiveBranches.max_branches"),
        ),
        (
            RawReport {
                partitions: 0,
                ..VALID
            },
            zero("UncountedPartitions.partitions"),
        ),
        (
            RawReport {
                servers: &["node-2", "node-1"],
                ..VALID
            },
            unordered("DomainMemory.servers"),
        ),
        (
            RawReport {
                servers: &["node-1", "node-1"],
                ..VALID
            },
            unordered("DomainMemory.servers"),
        ),
        (
            RawReport {
                count: wire::LiveBranchCount(255),
                ..VALID
            },
            variant("LiveBranches.count"),
        ),
        (
            RawReport {
                because: wire::UncountedReason(255),
                ..VALID
            },
            variant("UncountedPartitions.because"),
        ),
        (
            RawReport {
                answer: wire::ServerDomainMemory(255),
                ..VALID
            },
            variant("DomainMemoryOnServer.memory"),
        ),
        (
            RawReport {
                memory: wire::PhysicalMemory(255),
                ..VALID
            },
            variant("PhysicalMemory"),
        ),
        (
            RawReport {
                measurement: wire::BufferMeasurement(255),
                ..VALID
            },
            variant("ConnectorBuffer.measurement"),
        ),
        (
            RawReport {
                resource: Some(wire::LimitedResource(255)),
                ..VALID
            },
            WireDecodeError::UnknownEnumValue {
                field: "LimitedUse.resource",
                value: 255,
            },
        ),
        (
            RawReport {
                resource: None,
                ..VALID
            },
            WireDecodeError::MissingField {
                field: "LimitedUse.resource",
            },
        ),
        (
            RawReport {
                gpu: "GPU-1",
                ..VALID
            },
            no_gpu("WholeGpuMemory.gpu"),
        ),
        // The nil UUID names no GPU.
        (
            RawReport {
                gpu: "GPU-00000000-0000-0000-0000-000000000000",
                ..instance
            },
            no_gpu("GpuInstanceMemory.gpu"),
        ),
    ];
    for (raw, refusal) in cases {
        assert_eq!(decode_error(raw.decode()), refusal, "{raw:?}");
    }
}

/// A reply frame with a report, damaged at any of its bytes, and arbitrary bytes are refused with a
/// typed error or decode. A report that decodes is one the encoder writes: it reads back as itself,
/// and every figure and every line that follows from it can be worked out.
#[test]
fn bolero_damaged_domain_memory_frames_are_refused_or_keep_a_canonical_report() {
    let limits = SessionLimits::DEFAULT;
    let ReplyDelivery::Frame(frame) = reply(example())
        .encode(&limits)
        .assured("the example fits the default limits")
    else {
        panic!("the example is delivered in one frame");
    };
    let valid = frame.into_bytes();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let Some((&selector, damage)) = bytes.split_first() else {
                return;
            };
            let frame = if selector & 1 == 0 {
                let mut damaged = valid.to_vec();
                let (changes, _rest) = damage.as_chunks::<3>();
                for [low, high, change] in changes {
                    let position = usize::from(u16::from_le_bytes([*low, *high]));
                    let position = position % damaged.len();
                    damaged[position] ^= change;
                }
                bytes::Bytes::from(damaged)
            } else {
                bytes::Bytes::copy_from_slice(damage)
            };
            let Ok(verified) = VerifiedFrame::<ServerFrame>::verify(frame, &limits) else {
                return;
            };
            let Ok(ServerMessage::Reply(reply)) = ServerMessage::decode(&verified) else {
                return;
            };
            let ReplyBody::Command(outcome) = reply.body else {
                return;
            };
            if let Some(memory) = outcome.domain_memory {
                read_everything(&memory);
                round_trip(*memory);
            }
        });
}

/// Works out every figure and line a client shows of a report.
fn read_everything(memory: &DomainMemory) {
    assert!(memory.adds_up());
    assert!(!memory.total_text().is_empty());
    let graph_nodes = memory.graph_nodes();
    assert!(graph_nodes.len() >= memory.plans.len());
    for graph_node in graph_nodes {
        assert!(!graph_node.text().figure.is_empty());
    }
    for server in memory.servers.values() {
        assert!(!server.text().figure.is_empty());
    }
    for branches in &memory.branches {
        assert!(!branches.text().figure.is_empty());
    }
}

#[test]
fn bolero_domain_memory_reports_keep_every_part() {
    bolero::check!()
        .with_type::<[u8; 1024]>()
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(&input[1..], Domain::Vocabulary);
            // A plan alone can use all the bytes, so every other report leaves the plans out.
            let memory = if input[0] & 1 == 0 {
                arbitrary.domain_memory()
            } else {
                report(BTreeMap::from([(
                    arbitrary.cluster_node(),
                    ServerDomainMemory::Reported {
                        node: arbitrary.node_memory_reading(),
                        holdings: arbitrary.domain_holdings(),
                    },
                )]))
            };
            read_everything(&memory);
            round_trip(memory);
        });
}

#[test]
fn connector_buffer_owner_kinds_units_and_scopes_round_trip() {
    for &owner in ALL_BUFFER_OWNERS {
        let decoded = BufferOwner::try_from(wire::BufferOwner::from(owner))
            .expect("a declared buffer owner decodes");
        assert_eq!(decoded, owner);
    }
    for &unit in ALL_BUFFER_LIMIT_UNITS {
        let decoded = BufferLimitUnit::try_from(wire::BufferLimitUnit::from(unit))
            .expect("a declared buffer limit unit decodes");
        assert_eq!(decoded, unit);
    }
    for &scope in ALL_BUFFER_LIMIT_SCOPES {
        let decoded = BufferLimitScope::try_from(wire::BufferLimitScope::from(scope))
            .expect("a declared buffer limit scope decodes");
        assert_eq!(decoded, scope);
    }
}
