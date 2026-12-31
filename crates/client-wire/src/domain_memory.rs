//! What a domain's graph holds in memory on each server, beside what is planned for it, as the
//! outcome of `DESCRIBE DOMAIN` carries it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The FlatBuffers boundary of the report, the orders its collections are declared in,
//!   and the refusal of a repeated or unordered entry and of figures no servers can have measured.
//! - **Depends on.** The vocabulary's report, which works out every figure that follows from what
//!   travels, the encodings of a memory plan and of a server's memory reading, and the session
//!   codec bounds.
//! - **Must not know.** How a server measures what it holds, which servers are asked, or the text an
//!   answer renders the report as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the domain memory report wire encoding")
)]

use std::collections::BTreeSet;

use error_stack::{Report, ResultExt as _};
use flatbuffers::WIPOffset;
use nervix_models::{
    BufferLimit, BufferLimitScope, BufferLimitUnit, BufferMeasurement, BufferMemory, BufferOwner,
    BufferOwners, ClusterNodeName, DomainHoldings, DomainMemory, GpuUuid, GraphNodeHoldings,
    LimitedResource, LimitedUse, LiveBranchCount, LiveBranches, MeasuredMemory, NodeHoldings,
    NodeMemoryReading, PhysicalHoldings, PhysicalMemoryId, ServerDomainMemory, Uncounted,
    UncountedPartitions,
};

use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    common::{decode_node_ref, encode_node_ref},
    memory_plan::{Entry, decode_crowded, decode_plan, encode_crowded, encode_plan, ordered_map},
    node_inspection::memory::{decode_reading, encode_reading},
    wire,
};

wire_enum!(ALL_LIMITED_RESOURCES: LimitedResource => wire::LimitedResource {
    WindowState,
    CarriedState,
    GuestMemory,
    GuestTables,
});

wire_enum!(ALL_BUFFER_OWNERS: BufferOwner => wire::BufferOwner {
    Instance, Operation, TopicPartitionConsumer, Consumer, Connection, ClientPool, ClientSession, Listener,
});

wire_enum!(ALL_BUFFER_LIMIT_UNITS: BufferLimitUnit => wire::BufferLimitUnit {
    Bytes, Kilobytes, Kibibytes, Messages, FlowPermits, Connections, Commands, Rows, Batches, Frames, Headers, Packets,
    Records, Requests, Positions, Reports, Jobs, Lists, Receipts, Series, Samples, Discards,
});

wire_enum!(ALL_BUFFER_LIMIT_SCOPES: BufferLimitScope => wire::BufferLimitScope {
    PerOwner, PerFrame, PerRequest, PerConnection, PerMessage, PerPoll, PerResponse, PerStream,
    PerServer, PerValue, PerPacket, PerListener, FetchThreshold, PerDatabaseServer, PerProducerGrant,
});

/// Encodes the report a described domain carries.
pub(crate) fn encode_domain_memory<'fbb>(
    encoder: &mut Encoder<'fbb>,
    memory: &DomainMemory,
) -> Result<WIPOffset<wire::DomainMemory<'fbb>>, Report<WireEncodeError>> {
    let plans = encoder.table_vector("DomainMemory.plans", &memory.plans, encode_plan)?;
    let crowded = encoder.table_vector("DomainMemory.crowded", &memory.crowded, encode_crowded)?;
    let branches =
        encoder.table_vector("DomainMemory.branches", &memory.branches, encode_branches)?;
    encoder.entries("DomainMemory.servers", memory.servers.len())?;
    let mut servers = Vec::with_capacity(memory.servers.len());
    for (server, on_server) in &memory.servers {
        servers.push(encode_server(encoder, server, on_server)?);
        encoder.within_limit("DomainMemory.servers")?;
    }
    let servers = encoder.tables("DomainMemory.servers", &servers)?;
    Ok(wire::DomainMemory::create(
        encoder.fbb(),
        &wire::DomainMemoryArgs {
            plans: Some(plans),
            crowded: Some(crowded),
            branches: Some(branches),
            servers: Some(servers),
        },
    ))
}

/// Decodes the report a described domain carries.
pub(crate) fn decode_domain_memory(
    decoder: Decoder<'_>,
    memory: wire::DomainMemory<'_>,
) -> Result<DomainMemory, Report<WireDecodeError>> {
    let plans = decoder.table_vector("DomainMemory.plans", memory.plans(), |plan| {
        decode_plan(decoder, plan)
    })?;
    let mut planned = BTreeSet::new();
    if !plans.iter().all(|plan| planned.insert(plan.node())) {
        return Err(unordered("DomainMemory.plans"));
    }
    let crowded = decoder.table_vector("DomainMemory.crowded", memory.crowded(), |crowded| {
        decode_crowded(decoder, crowded)
    })?;
    let branches =
        decoder.table_vector("DomainMemory.branches", memory.branches(), |branches| {
            decode_branches(decoder, branches)
        })?;
    if !branches.is_sorted_by(|one, next| one.parametrizer < next.parametrizer) {
        return Err(unordered("DomainMemory.branches"));
    }
    let entries = decoder.table_vector("DomainMemory.servers", memory.servers(), |server| {
        decode_server(decoder, server)
    })?;
    let memory = DomainMemory {
        plans,
        crowded,
        branches,
        servers: ordered_map("DomainMemory.servers", entries)?,
    };
    if !memory.adds_up() {
        return Err(Report::new(WireDecodeError::InvalidValue {
            field: "DomainMemory.servers",
            kind: "report of measured memory",
        }));
    }
    Ok(memory)
}

/// The error for a collection that repeats an entry or lists it out of its order.
fn unordered(field: &'static str) -> Report<WireDecodeError> {
    Report::new(WireDecodeError::NonCanonicalSet { field })
}

fn encode_branches<'fbb>(
    branches: &LiveBranches,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::LiveBranches<'fbb>>, Report<WireEncodeError>> {
    let parametrizer = encoder.text("LiveBranches.parametrizer", branches.parametrizer.as_str())?;
    let count = match &branches.count {
        LiveBranchCount::Stopped => EncodedUnion::new(
            wire::LiveBranchCount::NoBranchRuns,
            wire::NoBranchRuns::create(encoder.fbb(), &wire::NoBranchRunsArgs {}),
        ),
        LiveBranchCount::Running { counted, uncounted } => {
            let uncounted =
                encoder.table_vector("CountedBranches.uncounted", uncounted, encode_uncounted)?;
            EncodedUnion::new(
                wire::LiveBranchCount::CountedBranches,
                wire::CountedBranches::create(
                    encoder.fbb(),
                    &wire::CountedBranchesArgs {
                        counted: *counted,
                        uncounted: Some(uncounted),
                    },
                ),
            )
        }
    };
    Ok(wire::LiveBranches::create(
        encoder.fbb(),
        &wire::LiveBranchesArgs {
            parametrizer: Some(parametrizer),
            max_branches: branches.max_branches.get(),
            count_type: count.discriminant,
            count: Some(count.value),
        },
    ))
}

fn decode_branches(
    decoder: Decoder<'_>,
    branches: wire::LiveBranches<'_>,
) -> Result<LiveBranches, Report<WireDecodeError>> {
    let count = if let Some(counted) = branches.count_as_counted_branches() {
        let uncounted =
            decoder.table_vector("CountedBranches.uncounted", counted.uncounted(), |table| {
                decode_uncounted(decoder, table)
            })?;
        if !uncounted.is_sorted_by(|one, next| one.because < next.because) {
            return Err(unordered("CountedBranches.uncounted"));
        }
        LiveBranchCount::Running {
            counted: counted.counted(),
            uncounted,
        }
    } else {
        match branches.count_type() {
            wire::LiveBranchCount::NoBranchRuns => LiveBranchCount::Stopped,
            undeclared => {
                return Err(decoder.unknown_union("LiveBranches.count", undeclared.0));
            }
        }
    };
    Ok(LiveBranches {
        parametrizer: decoder.name("LiveBranches.parametrizer", branches.parametrizer())?,
        max_branches: decoder.non_zero("LiveBranches.max_branches", branches.max_branches())?,
        count,
    })
}

fn encode_uncounted<'fbb>(
    uncounted: &UncountedPartitions,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::UncountedPartitions<'fbb>>, Report<WireEncodeError>> {
    let because = match &uncounted.because {
        Uncounted::WithoutServer => EncodedUnion::new(
            wire::UncountedReason::PartitionWithoutServer,
            wire::PartitionWithoutServer::create(
                encoder.fbb(),
                &wire::PartitionWithoutServerArgs {},
            ),
        ),
        Uncounted::Unanswered { server, reason } => {
            let server = encoder.text("PartitionUnanswered.server", server.as_str())?;
            let reason = encoder.text("PartitionUnanswered.reason", reason)?;
            EncodedUnion::new(
                wire::UncountedReason::PartitionUnanswered,
                wire::PartitionUnanswered::create(
                    encoder.fbb(),
                    &wire::PartitionUnansweredArgs {
                        server: Some(server),
                        reason: Some(reason),
                    },
                ),
            )
        }
        Uncounted::NotInstalled { server } => {
            let server = encoder.text("PartitionNotInstalled.server", server.as_str())?;
            EncodedUnion::new(
                wire::UncountedReason::PartitionNotInstalled,
                wire::PartitionNotInstalled::create(
                    encoder.fbb(),
                    &wire::PartitionNotInstalledArgs {
                        server: Some(server),
                    },
                ),
            )
        }
    };
    Ok(wire::UncountedPartitions::create(
        encoder.fbb(),
        &wire::UncountedPartitionsArgs {
            because_type: because.discriminant,
            because: Some(because.value),
            partitions: uncounted.partitions.get(),
        },
    ))
}

fn decode_uncounted(
    decoder: Decoder<'_>,
    uncounted: wire::UncountedPartitions<'_>,
) -> Result<UncountedPartitions, Report<WireDecodeError>> {
    let because = if let Some(unanswered) = uncounted.because_as_partition_unanswered() {
        Uncounted::Unanswered {
            server: decoder.name("PartitionUnanswered.server", unanswered.server())?,
            reason: decoder.text("PartitionUnanswered.reason", unanswered.reason())?,
        }
    } else if let Some(not_installed) = uncounted.because_as_partition_not_installed() {
        Uncounted::NotInstalled {
            server: decoder.name("PartitionNotInstalled.server", not_installed.server())?,
        }
    } else {
        match uncounted.because_type() {
            wire::UncountedReason::PartitionWithoutServer => Uncounted::WithoutServer,
            undeclared => {
                return Err(decoder.unknown_union("UncountedPartitions.because", undeclared.0));
            }
        }
    };
    Ok(UncountedPartitions {
        because,
        partitions: decoder.non_zero("UncountedPartitions.partitions", uncounted.partitions())?,
    })
}

fn encode_server<'fbb>(
    encoder: &mut Encoder<'fbb>,
    server: &ClusterNodeName,
    memory: &ServerDomainMemory,
) -> Result<WIPOffset<wire::DomainMemoryOnServer<'fbb>>, Report<WireEncodeError>> {
    let server = encoder.text("DomainMemoryOnServer.server", server.as_str())?;
    let memory = match memory {
        ServerDomainMemory::Reported { node, holdings } => EncodedUnion::new(
            wire::ServerDomainMemory::DomainHoldings,
            encode_holdings(encoder, node, holdings)?,
        ),
        ServerDomainMemory::Unavailable { reason, replicas } => {
            let reason = encoder.text("DomainHoldingsUnavailable.reason", reason)?;
            encoder.entries("DomainHoldingsUnavailable.replicas", replicas.len())?;
            let mut nodes = Vec::with_capacity(replicas.len());
            for node in replicas {
                nodes.push(encode_node_ref(encoder, node)?);
                encoder.within_limit("DomainHoldingsUnavailable.replicas")?;
            }
            let replicas = encoder.tables("DomainHoldingsUnavailable.replicas", &nodes)?;
            EncodedUnion::new(
                wire::ServerDomainMemory::DomainHoldingsUnavailable,
                wire::DomainHoldingsUnavailable::create(
                    encoder.fbb(),
                    &wire::DomainHoldingsUnavailableArgs {
                        reason: Some(reason),
                        replicas: Some(replicas),
                    },
                ),
            )
        }
    };
    Ok(wire::DomainMemoryOnServer::create(
        encoder.fbb(),
        &wire::DomainMemoryOnServerArgs {
            server: Some(server),
            memory_type: memory.discriminant,
            memory: Some(memory.value),
        },
    ))
}

fn decode_server(
    decoder: Decoder<'_>,
    server: wire::DomainMemoryOnServer<'_>,
) -> Result<Entry<ClusterNodeName, ServerDomainMemory>, Report<WireDecodeError>> {
    let key = decoder.name("DomainMemoryOnServer.server", server.server())?;
    if let Some(holdings) = server.memory_as_domain_holdings() {
        return Ok(Entry {
            key,
            value: decode_holdings(decoder, holdings)?,
        });
    }
    let Some(unavailable) = server.memory_as_domain_holdings_unavailable() else {
        return Err(decoder.unknown_union("DomainMemoryOnServer.memory", server.memory_type().0));
    };
    let replicas = decoder.table_vector(
        "DomainHoldingsUnavailable.replicas",
        unavailable.replicas(),
        |node| decode_node_ref(decoder, node),
    )?;
    if !replicas.is_sorted_by(|one, next| one < next) {
        return Err(unordered("DomainHoldingsUnavailable.replicas"));
    }
    Ok(Entry {
        key,
        value: ServerDomainMemory::Unavailable {
            reason: decoder.text("DomainHoldingsUnavailable.reason", unavailable.reason())?,
            replicas: replicas.into_iter().collect(),
        },
    })
}

fn encode_holdings<'fbb>(
    encoder: &mut Encoder<'fbb>,
    node: &NodeMemoryReading,
    holdings: &DomainHoldings,
) -> Result<WIPOffset<wire::DomainHoldings<'fbb>>, Report<WireEncodeError>> {
    let node = encode_reading(node, encoder)?;
    let memories = encoder.table_vector(
        "DomainHoldings.memories",
        &holdings.memories,
        encode_physical_holdings,
    )?;
    let nodes = encoder.table_vector("DomainHoldings.nodes", &holdings.nodes, encode_graph_node)?;
    Ok(wire::DomainHoldings::create(
        encoder.fbb(),
        &wire::DomainHoldingsArgs {
            node: Some(node),
            memories: Some(memories),
            nodes: Some(nodes),
        },
    ))
}

fn decode_holdings(
    decoder: Decoder<'_>,
    holdings: wire::DomainHoldings<'_>,
) -> Result<ServerDomainMemory, Report<WireDecodeError>> {
    let memories =
        decoder.table_vector("DomainHoldings.memories", holdings.memories(), |memory| {
            decode_physical_holdings(decoder, memory)
        })?;
    if !memories.is_sorted_by(|one, next| one.memory < next.memory) {
        return Err(unordered("DomainHoldings.memories"));
    }
    let nodes = decoder.table_vector("DomainHoldings.nodes", holdings.nodes(), |node| {
        decode_graph_node(decoder, node)
    })?;
    if !nodes.is_sorted_by(|one, next| (&one.node, one.memory) < (&next.node, next.memory)) {
        return Err(unordered("DomainHoldings.nodes"));
    }
    Ok(ServerDomainMemory::Reported {
        node: decode_reading(decoder, holdings.node())?,
        holdings: DomainHoldings { memories, nodes },
    })
}

fn encode_physical_memory(
    encoder: &mut Encoder<'_>,
    memory: PhysicalMemoryId,
) -> Result<EncodedUnion<wire::PhysicalMemory>, Report<WireEncodeError>> {
    Ok(match memory {
        PhysicalMemoryId::HostRam => EncodedUnion::new(
            wire::PhysicalMemory::ServerRam,
            wire::ServerRam::create(encoder.fbb(), &wire::ServerRamArgs {}),
        ),
        PhysicalMemoryId::Gpu(gpu) => {
            let gpu = encoder.text("WholeGpuMemory.gpu", &gpu.to_string())?;
            EncodedUnion::new(
                wire::PhysicalMemory::WholeGpuMemory,
                wire::WholeGpuMemory::create(
                    encoder.fbb(),
                    &wire::WholeGpuMemoryArgs { gpu: Some(gpu) },
                ),
            )
        }
        PhysicalMemoryId::GpuInstance { gpu, instance } => {
            let gpu = encoder.text("GpuInstanceMemory.gpu", &gpu.to_string())?;
            EncodedUnion::new(
                wire::PhysicalMemory::GpuInstanceMemory,
                wire::GpuInstanceMemory::create(
                    encoder.fbb(),
                    &wire::GpuInstanceMemoryArgs {
                        gpu: Some(gpu),
                        instance,
                    },
                ),
            )
        }
    })
}

/// One field of the union that names a physical memory, as its table reads it.
struct PhysicalMemoryField<'frame> {
    gpu: Option<wire::WholeGpuMemory<'frame>>,
    gpu_instance: Option<wire::GpuInstanceMemory<'frame>>,
    kind: wire::PhysicalMemory,
}

impl PhysicalMemoryField<'_> {
    fn decode(self, decoder: Decoder<'_>) -> Result<PhysicalMemoryId, Report<WireDecodeError>> {
        if let Some(whole) = self.gpu {
            return Ok(PhysicalMemoryId::Gpu(decode_gpu(
                decoder,
                "WholeGpuMemory.gpu",
                whole.gpu(),
            )?));
        }
        if let Some(part) = self.gpu_instance {
            return Ok(PhysicalMemoryId::GpuInstance {
                gpu: decode_gpu(decoder, "GpuInstanceMemory.gpu", part.gpu())?,
                instance: part.instance(),
            });
        }
        match self.kind {
            wire::PhysicalMemory::ServerRam => Ok(PhysicalMemoryId::HostRam),
            undeclared => Err(decoder.unknown_union("PhysicalMemory", undeclared.0)),
        }
    }
}

fn decode_gpu(
    decoder: Decoder<'_>,
    field: &'static str,
    gpu: &str,
) -> Result<GpuUuid, Report<WireDecodeError>> {
    let gpu = decoder.check_text(field, gpu)?;
    GpuUuid::parse(gpu).change_context(WireDecodeError::InvalidValue {
        field,
        kind: "GPU identifier",
    })
}

fn encode_physical_holdings<'fbb>(
    held: &PhysicalHoldings,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::PhysicalHoldings<'fbb>>, Report<WireEncodeError>> {
    let memory = encode_physical_memory(encoder, held.memory)?;
    let measured =
        wire::MeasuredMemory::new(held.measured.known_bytes(), held.measured.is_partial());
    Ok(wire::PhysicalHoldings::create(
        encoder.fbb(),
        &wire::PhysicalHoldingsArgs {
            memory_type: memory.discriminant,
            memory: Some(memory.value),
            measured: Some(&measured),
        },
    ))
}

fn decode_physical_holdings(
    decoder: Decoder<'_>,
    held: wire::PhysicalHoldings<'_>,
) -> Result<PhysicalHoldings, Report<WireDecodeError>> {
    let memory = PhysicalMemoryField {
        gpu: held.memory_as_whole_gpu_memory(),
        gpu_instance: held.memory_as_gpu_instance_memory(),
        kind: held.memory_type(),
    }
    .decode(decoder)?;
    let measured = held.measured();
    let measured = if measured.at_least() {
        MeasuredMemory::AtLeast(measured.known_bytes())
    } else {
        MeasuredMemory::Exactly(measured.known_bytes())
    };
    Ok(PhysicalHoldings { memory, measured })
}

fn encode_graph_node<'fbb>(
    held: &GraphNodeHoldings,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::GraphNodeHoldings<'fbb>>, Report<WireEncodeError>> {
    let node = encode_node_ref(encoder, &held.node)?;
    let memory = encode_physical_memory(encoder, held.memory)?;
    let NodeHoldings {
        own_bytes,
        shared_bytes,
        limited,
        buffers,
    } = &held.holdings;
    let limited = encoder.table_vector("GraphNodeHoldings.limited", limited, encode_limited)?;
    let buffers = encoder.table_vector(
        "GraphNodeHoldings.buffers",
        buffers,
        encode_connector_buffer,
    )?;
    Ok(wire::GraphNodeHoldings::create(
        encoder.fbb(),
        &wire::GraphNodeHoldingsArgs {
            node: Some(node),
            memory_type: memory.discriminant,
            memory: Some(memory.value),
            own_bytes: *own_bytes,
            shared_bytes: *shared_bytes,
            limited: Some(limited),
            buffers: Some(buffers),
        },
    ))
}

fn decode_graph_node(
    decoder: Decoder<'_>,
    held: wire::GraphNodeHoldings<'_>,
) -> Result<GraphNodeHoldings, Report<WireDecodeError>> {
    let memory = PhysicalMemoryField {
        gpu: held.memory_as_whole_gpu_memory(),
        gpu_instance: held.memory_as_gpu_instance_memory(),
        kind: held.memory_type(),
    }
    .decode(decoder)?;
    let limited = decoder.table_vector("GraphNodeHoldings.limited", held.limited(), |limited| {
        decode_limited(decoder, limited)
    })?;
    if !limited.is_sorted_by(|one, next| one.resource < next.resource) {
        return Err(unordered("GraphNodeHoldings.limited"));
    }
    let buffers = decoder.table_vector("GraphNodeHoldings.buffers", held.buffers(), |buffer| {
        decode_connector_buffer(decoder, buffer)
    })?;
    Ok(GraphNodeHoldings {
        node: decode_node_ref(decoder, held.node())?,
        memory,
        holdings: NodeHoldings {
            own_bytes: held.own_bytes(),
            shared_bytes: held.shared_bytes(),
            limited,
            buffers,
        },
    })
}

fn encode_limited<'fbb>(
    limited: &LimitedUse,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::LimitedUse<'fbb>>, Report<WireEncodeError>> {
    Ok(wire::LimitedUse::create(
        encoder.fbb(),
        &wire::LimitedUseArgs {
            resource: Some(limited.resource.into()),
            limit_bytes: limited.limit_bytes,
            copies: limited.copies,
            used_bytes: limited.used_bytes,
            fullest_bytes: limited.fullest_bytes,
        },
    ))
}

fn decode_limited(
    decoder: Decoder<'_>,
    limited: wire::LimitedUse<'_>,
) -> Result<LimitedUse, Report<WireDecodeError>> {
    Ok(LimitedUse {
        resource: decoder.required_enumeration("LimitedUse.resource", limited.resource())?,
        limit_bytes: limited.limit_bytes(),
        copies: limited.copies(),
        used_bytes: limited.used_bytes(),
        fullest_bytes: limited.fullest_bytes(),
    })
}

fn encode_connector_buffer<'fbb>(
    buffer: &BufferMemory,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::ConnectorBuffer<'fbb>>, Report<WireEncodeError>> {
    let connector = encoder.text("ConnectorBuffer.connector", &buffer.connector)?;
    let entity = encoder.text("ConnectorBuffer.entity", &buffer.entity)?;
    let name = encoder.text("ConnectorBuffer.buffer", &buffer.buffer)?;
    let bound = encoder.text("ConnectorBuffer.bound", &buffer.bound)?;
    let shared_client = encoder.optional_text(
        "ConnectorBuffer.shared_client",
        buffer
            .owners
            .client()
            .map(nervix_models::ClientName::as_str),
    )?;
    let limits = encoder.table_vector(
        "ConnectorBuffer.limits",
        &buffer.limits,
        |limit, encoder| {
            Ok(wire::BufferLimit::create(
                encoder.fbb(),
                &wire::BufferLimitArgs {
                    amount: limit.amount,
                    unit: Some(limit.unit.into()),
                    scope: Some(limit.scope.into()),
                },
            ))
        },
    )?;
    let measurement = match &buffer.measurement {
        BufferMeasurement::Measured { bytes } => EncodedUnion::new(
            wire::BufferMeasurement::MeasuredBuffer,
            wire::MeasuredBuffer::create(
                encoder.fbb(),
                &wire::MeasuredBufferArgs { bytes: *bytes },
            ),
        ),
        unmeasured => {
            let kind = match unmeasured {
                BufferMeasurement::Unknown => wire::UnmeasuredBufferKind::Unknown,
                BufferMeasurement::IncludedInNode => wire::UnmeasuredBufferKind::IncludedInNode,
                BufferMeasurement::SharedListener => wire::UnmeasuredBufferKind::SharedListener,
                BufferMeasurement::NoData => wire::UnmeasuredBufferKind::NoData,
                BufferMeasurement::Measured { .. } => unreachable!("encoded with its byte count"),
            };
            EncodedUnion::new(
                wire::BufferMeasurement::UnmeasuredBuffer,
                wire::UnmeasuredBuffer::create(
                    encoder.fbb(),
                    &wire::UnmeasuredBufferArgs { kind: Some(kind) },
                ),
            )
        }
    };
    Ok(wire::ConnectorBuffer::create(
        encoder.fbb(),
        &wire::ConnectorBufferArgs {
            connector: Some(connector),
            entity: Some(entity),
            buffer: Some(name),
            measurement_type: measurement.discriminant,
            measurement: Some(measurement.value),
            bound: Some(bound),
            owner: Some(buffer.owners.kind().into()),
            owner_count: buffer.owners.count(),
            shared_client,
            limits: Some(limits),
        },
    ))
}

fn decode_connector_buffer(
    decoder: Decoder<'_>,
    buffer: wire::ConnectorBuffer<'_>,
) -> Result<BufferMemory, Report<WireDecodeError>> {
    let measurement = if let Some(measured) = buffer.measurement_as_measured_buffer() {
        BufferMeasurement::Measured {
            bytes: measured.bytes(),
        }
    } else if let Some(unmeasured) = buffer.measurement_as_unmeasured_buffer() {
        match decoder.required("UnmeasuredBuffer.kind", unmeasured.kind())? {
            wire::UnmeasuredBufferKind::Unknown => BufferMeasurement::Unknown,
            wire::UnmeasuredBufferKind::IncludedInNode => BufferMeasurement::IncludedInNode,
            wire::UnmeasuredBufferKind::SharedListener => BufferMeasurement::SharedListener,
            wire::UnmeasuredBufferKind::NoData => BufferMeasurement::NoData,
            unknown => {
                return Err(Report::new(WireDecodeError::UnknownEnumValue {
                    field: "UnmeasuredBuffer.kind",
                    value: unknown.0,
                }));
            }
        }
    } else {
        return Err(
            decoder.unknown_union("ConnectorBuffer.measurement", buffer.measurement_type().0)
        );
    };
    let owner = decoder.required_enumeration("ConnectorBuffer.owner", buffer.owner())?;
    let count = buffer.owner_count();
    let owners = match buffer.shared_client() {
        Some(client) if owner == BufferOwner::ClientPool => BufferOwners::SharedClient {
            client: decoder.name("ConnectorBuffer.shared_client", client)?,
            pools: count,
        },
        Some(_) => {
            return Err(Report::new(WireDecodeError::InvalidValue {
                field: "ConnectorBuffer.shared_client",
                kind: "name of a shared pool owner",
            }));
        }
        None => BufferOwners::Independent { kind: owner, count },
    };
    let limits = decoder.table_vector("ConnectorBuffer.limits", buffer.limits(), |limit| {
        Ok(BufferLimit {
            amount: limit.amount(),
            unit: decoder.required_enumeration("BufferLimit.unit", limit.unit())?,
            scope: decoder.required_enumeration("BufferLimit.scope", limit.scope())?,
        })
    })?;
    Ok(BufferMemory {
        connector: decoder.text("ConnectorBuffer.connector", buffer.connector())?,
        entity: decoder.text("ConnectorBuffer.entity", buffer.entity())?,
        buffer: decoder.text("ConnectorBuffer.buffer", buffer.buffer())?,
        measurement,
        bound: decoder.text("ConnectorBuffer.bound", buffer.bound())?,
        owners,
        limits,
    })
}

#[cfg(test)]
pub(crate) mod tests;
