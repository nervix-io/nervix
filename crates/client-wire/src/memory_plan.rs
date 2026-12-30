//! What a graph is planned to hold in memory, as a transaction's report and a command's warnings
//! carry it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The FlatBuffers boundary of memory plans, of the room they are compared with and of
//!   the warnings they raise, and the orders their collections are declared in.
//! - **Depends on.** The vocabulary's plan, which derives every figure and refuses parts that
//!   describe none, and the session codec bounds.
//! - **Must not know.** How a node is planned, where a room was read or how a warning is worded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the memory plan wire encoding")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
};

use error_stack::{Report, ResultExt as _};
use flatbuffers::{ForwardsUOffset, Vector, WIPOffset};
use nervix_models::{
    AssessedNode, AwaitingMemory, ClusterNodeName, ControlGroup, CrowdedParametrizer, HeldPer,
    HoldingLimit, MemoryAssessment, MemoryFigure, MemoryRequest, MemoryRoom, MemoryRoomBound,
    MemoryWarnings, MissingMemoryFigure, NodeMemoryPlan, NodeMemoryPlanParts, NodeShortfall,
    ParametrizerName, PlanBasis, PlannedHolding, PlannedHoldingKind, PlannedMemory,
    PlannedServerRoom, PlannedUnitRange, PlannedUnitRun, PlannedUnits, RunningCopies,
    ServerShortfall, UnitsOnServer, UnlimitedHolding,
};

use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    common::{decode_node_ref, encode_node_ref},
    wire,
};

wire_enum!(ALL_PLAN_BASES: PlanBasis => wire::PlanBasis {
    Request,
    Maximum,
});

/// Encodes the assessment one step of a transaction carries.
pub(crate) fn encode_assessment<'fbb>(
    encoder: &mut Encoder<'fbb>,
    assessment: &MemoryAssessment,
) -> Result<WIPOffset<wire::MemoryAssessment<'fbb>>, Report<WireEncodeError>> {
    let nodes = encoder.table_vector("MemoryAssessment.nodes", &assessment.nodes, encode_node)?;
    encoder.entries("MemoryAssessment.servers", assessment.servers.len())?;
    let mut servers = Vec::with_capacity(assessment.servers.len());
    for (server, room) in &assessment.servers {
        servers.push(encode_server(encoder, server, room)?);
        encoder.within_limit("MemoryAssessment.servers")?;
    }
    let servers = encoder.tables("MemoryAssessment.servers", &servers)?;
    let crowded = encoder.table_vector(
        "MemoryAssessment.crowded",
        &assessment.crowded,
        encode_crowded,
    )?;
    Ok(wire::MemoryAssessment::create(
        encoder.fbb(),
        &wire::MemoryAssessmentArgs {
            nodes: Some(nodes),
            servers: Some(servers),
            crowded: Some(crowded),
        },
    ))
}

/// Decodes the assessment one step of a transaction carries.
pub(crate) fn decode_assessment(
    decoder: Decoder<'_>,
    assessment: wire::MemoryAssessment<'_>,
) -> Result<MemoryAssessment, Report<WireDecodeError>> {
    let nodes = decoder.table_vector("MemoryAssessment.nodes", assessment.nodes(), |node| {
        decode_node(decoder, node)
    })?;
    let entries =
        decoder.table_vector("MemoryAssessment.servers", assessment.servers(), |server| {
            decode_server(decoder, server)
        })?;
    let servers = ordered_map("MemoryAssessment.servers", entries)?;
    let crowded = decoder.table_vector(
        "MemoryAssessment.crowded",
        assessment.crowded(),
        |crowded| decode_crowded(decoder, crowded),
    )?;
    Ok(MemoryAssessment {
        nodes,
        servers,
        crowded,
    })
}

/// Encodes what a command warns about.
pub(crate) fn encode_warnings<'fbb>(
    encoder: &mut Encoder<'fbb>,
    warnings: &MemoryWarnings,
) -> Result<WIPOffset<wire::MemoryWarnings<'fbb>>, Report<WireEncodeError>> {
    let shortfalls = encoder.table_vector(
        "MemoryWarnings.shortfalls",
        &warnings.shortfalls,
        encode_server_shortfall,
    )?;
    let awaiting = encoder.table_vector(
        "MemoryWarnings.awaiting",
        &warnings.awaiting,
        encode_awaiting,
    )?;
    let crowded =
        encoder.table_vector("MemoryWarnings.crowded", &warnings.crowded, encode_crowded)?;
    Ok(wire::MemoryWarnings::create(
        encoder.fbb(),
        &wire::MemoryWarningsArgs {
            shortfalls: Some(shortfalls),
            awaiting: Some(awaiting),
            crowded: Some(crowded),
        },
    ))
}

/// Decodes what a command warns about.
pub(crate) fn decode_warnings(
    decoder: Decoder<'_>,
    warnings: wire::MemoryWarnings<'_>,
) -> Result<MemoryWarnings, Report<WireDecodeError>> {
    let shortfalls = decoder.table_vector(
        "MemoryWarnings.shortfalls",
        warnings.shortfalls(),
        |shortfall| decode_server_shortfall(decoder, shortfall),
    )?;
    let awaiting =
        decoder.table_vector("MemoryWarnings.awaiting", warnings.awaiting(), |awaiting| {
            decode_awaiting(decoder, awaiting)
        })?;
    let crowded =
        decoder.table_vector("MemoryWarnings.crowded", warnings.crowded(), |crowded| {
            decode_crowded(decoder, crowded)
        })?;
    Ok(MemoryWarnings {
        shortfalls,
        awaiting,
        crowded,
    })
}

/// One entry of a collection that is sent in the order of its keys.
pub(crate) struct Entry<K, V> {
    pub(crate) key: K,
    pub(crate) value: V,
}

/// The map `entries` make up, unless one of them repeats a key or comes before an earlier one.
pub(crate) fn ordered_map<K: Ord, V>(
    field: &'static str,
    entries: Vec<Entry<K, V>>,
) -> Result<BTreeMap<K, V>, Report<WireDecodeError>> {
    let mut map = BTreeMap::new();
    for Entry { key, value } in entries {
        if let Some((latest, _)) = map.last_key_value()
            && *latest >= key
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet { field }));
        }
        map.insert(key, value);
    }
    Ok(map)
}

fn planned_memory(planned: PlannedMemory) -> wire::PlannedMemory {
    wire::PlannedMemory::new(planned.known_bytes(), planned.is_partial())
}

fn decode_planned_memory(planned: &wire::PlannedMemory) -> PlannedMemory {
    if planned.at_least() {
        PlannedMemory::AtLeast(planned.known_bytes())
    } else {
        PlannedMemory::Exactly(planned.known_bytes())
    }
}

fn encode_node<'fbb>(
    node: &AssessedNode,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::AssessedNode<'fbb>>, Report<WireEncodeError>> {
    let plan = encode_plan(&node.plan, encoder)?;
    encoder.entries("AssessedNode.elsewhere", node.elsewhere.len())?;
    let mut elsewhere = Vec::with_capacity(node.elsewhere.len());
    for (server, other) in &node.elsewhere {
        let server = encoder.text("RoomElsewhere.server", server.as_str())?;
        let other = encoder.text("RoomElsewhere.other", other.as_str())?;
        elsewhere.push(wire::RoomElsewhere::create(
            encoder.fbb(),
            &wire::RoomElsewhereArgs {
                server: Some(server),
                other: Some(other),
            },
        ));
        encoder.within_limit("AssessedNode.elsewhere")?;
    }
    let elsewhere = encoder.tables("AssessedNode.elsewhere", &elsewhere)?;
    Ok(wire::AssessedNode::create(
        encoder.fbb(),
        &wire::AssessedNodeArgs {
            plan: Some(plan),
            elsewhere: Some(elsewhere),
        },
    ))
}

fn decode_node(
    decoder: Decoder<'_>,
    node: wire::AssessedNode<'_>,
) -> Result<AssessedNode, Report<WireDecodeError>> {
    let plan = decode_plan(decoder, node.plan())?;
    let entries =
        decoder.table_vector("AssessedNode.elsewhere", node.elsewhere(), |elsewhere| {
            Ok(Entry {
                key: decoder.name("RoomElsewhere.server", elsewhere.server())?,
                value: decoder.name("RoomElsewhere.other", elsewhere.other())?,
            })
        })?;
    Ok(AssessedNode {
        plan,
        elsewhere: ordered_map("AssessedNode.elsewhere", entries)?,
    })
}

pub(crate) fn encode_plan<'fbb>(
    plan: &NodeMemoryPlan,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::NodeMemoryPlan<'fbb>>, Report<WireEncodeError>> {
    let node = encode_node_ref(encoder, plan.node())?;
    let copies = plan.copies();
    encoder.entries(
        "NodeMemoryPlan.copies_for_branches_of",
        copies.parametrizers.len(),
    )?;
    let mut parametrizers = Vec::with_capacity(copies.parametrizers.len());
    for parametrizer in &copies.parametrizers {
        parametrizers.push(encoder.text(
            "NodeMemoryPlan.copies_for_branches_of",
            parametrizer.as_str(),
        )?);
    }
    let parametrizers = encoder.tables("NodeMemoryPlan.copies_for_branches_of", &parametrizers)?;
    let holdings =
        encoder.table_vector("NodeMemoryPlan.holdings", plan.holdings(), encode_holding)?;
    let units = encode_units(encoder, plan.units())?;
    Ok(wire::NodeMemoryPlan::create(
        encoder.fbb(),
        &wire::NodeMemoryPlanArgs {
            node: Some(node),
            request: plan.request().map(|request| request.bytes().get()),
            copies_for_branches_of: Some(parametrizers),
            copy_outside_branches: copies.outside_branches,
            holdings: Some(holdings),
            units_type: units.discriminant,
            units: Some(units.value),
        },
    ))
}

pub(crate) fn decode_plan(
    decoder: Decoder<'_>,
    plan: wire::NodeMemoryPlan<'_>,
) -> Result<NodeMemoryPlan, Report<WireDecodeError>> {
    let node = decode_node_ref(decoder, plan.node())?;
    let request = match plan.request() {
        Some(bytes) => Some(MemoryRequest::new(
            decoder.non_zero("NodeMemoryPlan.request", bytes)?,
        )),
        None => None,
    };
    let field = "NodeMemoryPlan.copies_for_branches_of";
    let names = plan.copies_for_branches_of();
    decoder.entries(field, names.len())?;
    let mut parametrizers = BTreeSet::<ParametrizerName>::new();
    for name in names.iter() {
        let parametrizer = decoder.name(field, name)?;
        if let Some(latest) = parametrizers.last()
            && *latest >= parametrizer
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet { field }));
        }
        parametrizers.insert(parametrizer);
    }
    let holdings = decoder.table_vector("NodeMemoryPlan.holdings", plan.holdings(), |holding| {
        decode_holding(decoder, holding)
    })?;
    let units = decode_units(decoder, plan)?;
    NodeMemoryPlan::new(NodeMemoryPlanParts {
        node,
        request,
        copies: RunningCopies {
            parametrizers,
            outside_branches: plan.copy_outside_branches(),
        },
        holdings,
        units,
    })
    .change_context(WireDecodeError::InvalidValue {
        field: "NodeMemoryPlan",
        kind: "memory plan",
    })
}

fn encode_holding<'fbb>(
    holding: &PlannedHolding,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::PlannedHolding<'fbb>>, Report<WireEncodeError>> {
    let kind = encode_holding_kind(encoder, &holding.kind)?;
    let per = encode_held_per(encoder, &holding.per)?;
    let limit = encode_limit(encoder, &holding.limit)?;
    Ok(wire::PlannedHolding::create(
        encoder.fbb(),
        &wire::PlannedHoldingArgs {
            kind_type: kind.discriminant,
            kind: Some(kind.value),
            per_type: per.discriminant,
            per: Some(per.value),
            limit_type: limit.discriminant,
            limit: Some(limit.value),
        },
    ))
}

fn decode_holding(
    decoder: Decoder<'_>,
    holding: wire::PlannedHolding<'_>,
) -> Result<PlannedHolding, Report<WireDecodeError>> {
    Ok(PlannedHolding {
        kind: decode_holding_kind(decoder, holding)?,
        per: decode_held_per(decoder, holding)?,
        limit: decode_limit(decoder, holding)?,
    })
}

fn encode_held_per(
    encoder: &mut Encoder<'_>,
    per: &HeldPer,
) -> Result<EncodedUnion<wire::HeldPer>, Report<WireEncodeError>> {
    match per {
        HeldPer::Unit => Ok(EncodedUnion::new(
            wire::HeldPer::HeldPerUnit,
            wire::HeldPerUnit::create(encoder.fbb(), &wire::HeldPerUnitArgs {}),
        )),
        HeldPer::Branch { parametrizer } => {
            let parametrizer = encoder.text("HeldPerBranch.parametrizer", parametrizer.as_str())?;
            let per_branch = wire::HeldPerBranch::create(
                encoder.fbb(),
                &wire::HeldPerBranchArgs {
                    parametrizer: Some(parametrizer),
                },
            );
            Ok(EncodedUnion::new(wire::HeldPer::HeldPerBranch, per_branch))
        }
        HeldPer::Partition { parametrizer } => {
            let parametrizer =
                encoder.text("HeldPerPartition.parametrizer", parametrizer.as_str())?;
            let per_partition = wire::HeldPerPartition::create(
                encoder.fbb(),
                &wire::HeldPerPartitionArgs {
                    parametrizer: Some(parametrizer),
                },
            );
            Ok(EncodedUnion::new(
                wire::HeldPer::HeldPerPartition,
                per_partition,
            ))
        }
    }
}

fn decode_held_per(
    decoder: Decoder<'_>,
    holding: wire::PlannedHolding<'_>,
) -> Result<HeldPer, Report<WireDecodeError>> {
    if let Some(per_branch) = holding.per_as_held_per_branch() {
        return Ok(HeldPer::Branch {
            parametrizer: decoder.name("HeldPerBranch.parametrizer", per_branch.parametrizer())?,
        });
    }
    if let Some(per_partition) = holding.per_as_held_per_partition() {
        return Ok(HeldPer::Partition {
            parametrizer: decoder.name(
                "HeldPerPartition.parametrizer",
                per_partition.parametrizer(),
            )?,
        });
    }
    match holding.per_type() {
        wire::HeldPer::HeldPerUnit => Ok(HeldPer::Unit),
        undeclared => Err(decoder.unknown_union("PlannedHolding.per", undeclared.0)),
    }
}

fn encode_holding_kind(
    encoder: &mut Encoder<'_>,
    kind: &PlannedHoldingKind,
) -> Result<EncodedUnion<wire::PlannedHoldingKind>, Report<WireEncodeError>> {
    let single = match kind {
        PlannedHoldingKind::RouteOutput { relay, buffers } => {
            let relay = encoder.text("RouteOutputHolding.relay", relay.as_str())?;
            let output = wire::RouteOutputHolding::create(
                encoder.fbb(),
                &wire::RouteOutputHoldingArgs {
                    relay: Some(relay),
                    buffers: buffers.get(),
                },
            );
            return Ok(EncodedUnion::new(
                wire::PlannedHoldingKind::RouteOutputHolding,
                output,
            ));
        }
        PlannedHoldingKind::ErrorOutput { relay, buffers } => {
            let relay = encoder.text("ErrorOutputHolding.relay", relay.as_str())?;
            let output = wire::ErrorOutputHolding::create(
                encoder.fbb(),
                &wire::ErrorOutputHoldingArgs {
                    relay: Some(relay),
                    buffers: buffers.get(),
                },
            );
            return Ok(EncodedUnion::new(
                wire::PlannedHoldingKind::ErrorOutputHolding,
                output,
            ));
        }
        PlannedHoldingKind::CollectedInput { relay } => {
            let relay = encoder.text("CollectedInputHolding.relay", relay.as_str())?;
            let input = wire::CollectedInputHolding::create(
                encoder.fbb(),
                &wire::CollectedInputHoldingArgs { relay: Some(relay) },
            );
            return Ok(EncodedUnion::new(
                wire::PlannedHoldingKind::CollectedInputHolding,
                input,
            ));
        }
        PlannedHoldingKind::RelayBatches { capacity } => {
            let batches = wire::RelayBatchesHolding::create(
                encoder.fbb(),
                &wire::RelayBatchesHoldingArgs {
                    capacity: capacity.get(),
                },
            );
            return Ok(EncodedUnion::new(
                wire::PlannedHoldingKind::RelayBatchesHolding,
                batches,
            ));
        }
        PlannedHoldingKind::GuestTables { elements } => {
            let tables = wire::GuestTablesHolding::create(
                encoder.fbb(),
                &wire::GuestTablesHoldingArgs {
                    elements: *elements,
                },
            );
            return Ok(EncodedUnion::new(
                wire::PlannedHoldingKind::GuestTablesHolding,
                tables,
            ));
        }
        PlannedHoldingKind::GuestSaves { saves } => {
            let saves = wire::GuestSavesHolding::create(
                encoder.fbb(),
                &wire::GuestSavesHoldingArgs { saves: saves.get() },
            );
            return Ok(EncodedUnion::new(
                wire::PlannedHoldingKind::GuestSavesHolding,
                saves,
            ));
        }
        PlannedHoldingKind::WaitingInput => wire::SingleHoldingKind::WaitingInput,
        PlannedHoldingKind::Emission => wire::SingleHoldingKind::Emission,
        PlannedHoldingKind::EmittedRows => wire::SingleHoldingKind::EmittedRows,
        PlannedHoldingKind::MaterializedRow => wire::SingleHoldingKind::MaterializedRow,
        PlannedHoldingKind::RememberedKeys => wire::SingleHoldingKind::RememberedKeys,
        PlannedHoldingKind::OrderingKeys => wire::SingleHoldingKind::OrderingKeys,
        PlannedHoldingKind::WaitingRecords => wire::SingleHoldingKind::WaitingRecords,
        PlannedHoldingKind::WindowState => wire::SingleHoldingKind::WindowState,
        PlannedHoldingKind::CarriedState => wire::SingleHoldingKind::CarriedState,
        PlannedHoldingKind::GuestMemory => wire::SingleHoldingKind::GuestMemory,
        PlannedHoldingKind::UndecidedInput => wire::SingleHoldingKind::UndecidedInput,
        PlannedHoldingKind::PausedInput => wire::SingleHoldingKind::PausedInput,
        PlannedHoldingKind::HashMapRows => wire::SingleHoldingKind::HashMapRows,
    };
    let single = wire::SingleHolding::create(
        encoder.fbb(),
        &wire::SingleHoldingArgs { kind: Some(single) },
    );
    Ok(EncodedUnion::new(
        wire::PlannedHoldingKind::SingleHolding,
        single,
    ))
}

fn decode_holding_kind(
    decoder: Decoder<'_>,
    holding: wire::PlannedHolding<'_>,
) -> Result<PlannedHoldingKind, Report<WireDecodeError>> {
    if let Some(output) = holding.kind_as_route_output_holding() {
        return Ok(PlannedHoldingKind::RouteOutput {
            relay: decoder.name("RouteOutputHolding.relay", output.relay())?,
            buffers: decoder.non_zero("RouteOutputHolding.buffers", output.buffers())?,
        });
    }
    if let Some(output) = holding.kind_as_error_output_holding() {
        return Ok(PlannedHoldingKind::ErrorOutput {
            relay: decoder.name("ErrorOutputHolding.relay", output.relay())?,
            buffers: decoder.non_zero("ErrorOutputHolding.buffers", output.buffers())?,
        });
    }
    if let Some(input) = holding.kind_as_collected_input_holding() {
        return Ok(PlannedHoldingKind::CollectedInput {
            relay: decoder.name("CollectedInputHolding.relay", input.relay())?,
        });
    }
    if let Some(batches) = holding.kind_as_relay_batches_holding() {
        return Ok(PlannedHoldingKind::RelayBatches {
            capacity: decoder.non_zero("RelayBatchesHolding.capacity", batches.capacity())?,
        });
    }
    if let Some(tables) = holding.kind_as_guest_tables_holding() {
        return Ok(PlannedHoldingKind::GuestTables {
            elements: tables.elements(),
        });
    }
    if let Some(guest) = holding.kind_as_guest_saves_holding() {
        return Ok(PlannedHoldingKind::GuestSaves {
            saves: decoder.non_zero("GuestSavesHolding.saves", guest.saves())?,
        });
    }
    let Some(single) = holding.kind_as_single_holding() else {
        return Err(decoder.unknown_union("PlannedHolding.kind", holding.kind_type().0));
    };
    let field = "SingleHolding.kind";
    match decoder.required(field, single.kind())? {
        wire::SingleHoldingKind::WaitingInput => Ok(PlannedHoldingKind::WaitingInput),
        wire::SingleHoldingKind::Emission => Ok(PlannedHoldingKind::Emission),
        wire::SingleHoldingKind::EmittedRows => Ok(PlannedHoldingKind::EmittedRows),
        wire::SingleHoldingKind::MaterializedRow => Ok(PlannedHoldingKind::MaterializedRow),
        wire::SingleHoldingKind::RememberedKeys => Ok(PlannedHoldingKind::RememberedKeys),
        wire::SingleHoldingKind::OrderingKeys => Ok(PlannedHoldingKind::OrderingKeys),
        wire::SingleHoldingKind::WaitingRecords => Ok(PlannedHoldingKind::WaitingRecords),
        wire::SingleHoldingKind::WindowState => Ok(PlannedHoldingKind::WindowState),
        wire::SingleHoldingKind::CarriedState => Ok(PlannedHoldingKind::CarriedState),
        wire::SingleHoldingKind::GuestMemory => Ok(PlannedHoldingKind::GuestMemory),
        wire::SingleHoldingKind::UndecidedInput => Ok(PlannedHoldingKind::UndecidedInput),
        wire::SingleHoldingKind::PausedInput => Ok(PlannedHoldingKind::PausedInput),
        wire::SingleHoldingKind::HashMapRows => Ok(PlannedHoldingKind::HashMapRows),
        undeclared => Err(undeclared_enum(field, undeclared.0)),
    }
}

/// The error for an enum value the schema does not declare.
fn undeclared_enum(field: &'static str, value: u8) -> Report<WireDecodeError> {
    Report::new(WireDecodeError::UnknownEnumValue { field, value })
}

fn encode_limit(
    encoder: &mut Encoder<'_>,
    limit: &HoldingLimit,
) -> Result<EncodedUnion<wire::HoldingLimit>, Report<WireEncodeError>> {
    let (known_bytes, because) = match limit {
        HoldingLimit::Bytes(bytes) => {
            let declared = wire::DeclaredLimit::create(
                encoder.fbb(),
                &wire::DeclaredLimitArgs { bytes: *bytes },
            );
            return Ok(EncodedUnion::new(
                wire::HoldingLimit::DeclaredLimit,
                declared,
            ));
        }
        HoldingLimit::Unlimited {
            known_bytes,
            because,
        } => (*known_bytes, because),
    };
    let because = encode_unlimited_reason(encoder, because)?;
    let unlimited = wire::NoDeclaredLimit::create(
        encoder.fbb(),
        &wire::NoDeclaredLimitArgs {
            known_bytes,
            because_type: because.discriminant,
            because: Some(because.value),
        },
    );
    Ok(EncodedUnion::new(
        wire::HoldingLimit::NoDeclaredLimit,
        unlimited,
    ))
}

fn encode_unlimited_reason(
    encoder: &mut Encoder<'_>,
    because: &UnlimitedHolding,
) -> Result<EncodedUnion<wire::UnlimitedReason>, Report<WireEncodeError>> {
    let reason = match because {
        UnlimitedHolding::WrittenWithoutLimit { writer } => {
            let writer = encode_node_ref(encoder, writer)?;
            let writer = wire::WriterWithoutLimit::create(
                encoder.fbb(),
                &wire::WriterWithoutLimitArgs {
                    writer: Some(writer),
                },
            );
            return Ok(EncodedUnion::new(
                wire::UnlimitedReason::WriterWithoutLimit,
                writer,
            ));
        }
        UnlimitedHolding::FlushImmediate => wire::MissingLimitReason::FlushImmediate,
        UnlimitedHolding::CollectWithoutMaxBatchSize => {
            wire::MissingLimitReason::CollectWithoutMaxBatchSize
        }
        UnlimitedHolding::WithoutMaxStateSize => wire::MissingLimitReason::WithoutMaxStateSize,
        UnlimitedHolding::NoLimitToDeclare => wire::MissingLimitReason::NoLimitToDeclare,
    };
    let missing = wire::MissingLimit::create(
        encoder.fbb(),
        &wire::MissingLimitArgs {
            reason: Some(reason),
        },
    );
    Ok(EncodedUnion::new(
        wire::UnlimitedReason::MissingLimit,
        missing,
    ))
}

fn decode_limit(
    decoder: Decoder<'_>,
    holding: wire::PlannedHolding<'_>,
) -> Result<HoldingLimit, Report<WireDecodeError>> {
    if let Some(declared) = holding.limit_as_declared_limit() {
        return Ok(HoldingLimit::Bytes(declared.bytes()));
    }
    let Some(unlimited) = holding.limit_as_no_declared_limit() else {
        return Err(decoder.unknown_union("PlannedHolding.limit", holding.limit_type().0));
    };
    Ok(HoldingLimit::Unlimited {
        known_bytes: unlimited.known_bytes(),
        because: decode_unlimited_reason(decoder, unlimited)?,
    })
}

fn decode_unlimited_reason(
    decoder: Decoder<'_>,
    unlimited: wire::NoDeclaredLimit<'_>,
) -> Result<UnlimitedHolding, Report<WireDecodeError>> {
    if let Some(writer) = unlimited.because_as_writer_without_limit() {
        return Ok(UnlimitedHolding::WrittenWithoutLimit {
            writer: decode_node_ref(decoder, writer.writer())?,
        });
    }
    let Some(missing) = unlimited.because_as_missing_limit() else {
        return Err(decoder.unknown_union("NoDeclaredLimit.because", unlimited.because_type().0));
    };
    let field = "MissingLimit.reason";
    match decoder.required(field, missing.reason())? {
        wire::MissingLimitReason::FlushImmediate => Ok(UnlimitedHolding::FlushImmediate),
        wire::MissingLimitReason::CollectWithoutMaxBatchSize => {
            Ok(UnlimitedHolding::CollectWithoutMaxBatchSize)
        }
        wire::MissingLimitReason::WithoutMaxStateSize => Ok(UnlimitedHolding::WithoutMaxStateSize),
        wire::MissingLimitReason::NoLimitToDeclare => Ok(UnlimitedHolding::NoLimitToDeclare),
        undeclared => Err(undeclared_enum(field, undeclared.0)),
    }
}

fn encode_units(
    encoder: &mut Encoder<'_>,
    units: &PlannedUnits,
) -> Result<EncodedUnion<wire::PlannedUnits>, Report<WireEncodeError>> {
    match units {
        PlannedUnits::Scheduled { runs } => {
            let runs = encoder.table_vector("ScheduledUnits.runs", runs, encode_run)?;
            let scheduled = wire::ScheduledUnits::create(
                encoder.fbb(),
                &wire::ScheduledUnitsArgs { runs: Some(runs) },
            );
            Ok(EncodedUnion::new(
                wire::PlannedUnits::ScheduledUnits,
                scheduled,
            ))
        }
        PlannedUnits::AwaitingPartitions { units, branches } => {
            let branches = encode_branches(encoder, "UnitsAwaitingPartitions.branches", branches)?;
            let awaiting = wire::UnitsAwaitingPartitions::create(
                encoder.fbb(),
                &wire::UnitsAwaitingPartitionsArgs {
                    units: units.map(|units| units.get()),
                    branches: Some(branches),
                },
            );
            Ok(EncodedUnion::new(
                wire::PlannedUnits::UnitsAwaitingPartitions,
                awaiting,
            ))
        }
    }
}

fn decode_units(
    decoder: Decoder<'_>,
    plan: wire::NodeMemoryPlan<'_>,
) -> Result<PlannedUnits, Report<WireDecodeError>> {
    if let Some(scheduled) = plan.units_as_scheduled_units() {
        let runs = decoder.table_vector("ScheduledUnits.runs", scheduled.runs(), |run| {
            decode_run(decoder, run)
        })?;
        return Ok(PlannedUnits::Scheduled { runs });
    }
    let Some(awaiting) = plan.units_as_units_awaiting_partitions() else {
        return Err(decoder.unknown_union("NodeMemoryPlan.units", plan.units_type().0));
    };
    let units = match awaiting.units() {
        Some(units) => Some(decoder.non_zero("UnitsAwaitingPartitions.units", units)?),
        None => None,
    };
    Ok(PlannedUnits::AwaitingPartitions {
        units,
        branches: decode_branches(
            decoder,
            "UnitsAwaitingPartitions.branches",
            awaiting.branches(),
        )?,
    })
}

fn encode_run<'fbb>(
    run: &PlannedUnitRun,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::PlannedUnitRun<'fbb>>, Report<WireEncodeError>> {
    let range = encode_range(encoder, run.range);
    let branches = encode_branches(encoder, "PlannedUnitRun.branches", &run.branches)?;
    let partitions = encode_partitions(encoder, &run.partitions)?;
    encoder.entries("PlannedUnitRun.servers", run.servers.len())?;
    let mut servers = Vec::with_capacity(run.servers.len());
    for (server, on_server) in &run.servers {
        let server = encoder.text("UnitsOnServer.server", server.as_str())?;
        servers.push(wire::UnitsOnServer::create(
            encoder.fbb(),
            &wire::UnitsOnServerArgs {
                server: Some(server),
                units: on_server.units.get(),
                added: on_server.added,
            },
        ));
        encoder.within_limit("PlannedUnitRun.servers")?;
    }
    let servers = encoder.tables("PlannedUnitRun.servers", &servers)?;
    Ok(wire::PlannedUnitRun::create(
        encoder.fbb(),
        &wire::PlannedUnitRunArgs {
            range_type: range.discriminant,
            range: Some(range.value),
            branches: Some(branches),
            partitions: Some(partitions),
            servers: Some(servers),
        },
    ))
}

fn decode_run(
    decoder: Decoder<'_>,
    run: wire::PlannedUnitRun<'_>,
) -> Result<PlannedUnitRun, Report<WireDecodeError>> {
    let range = decode_range(decoder, run)?;
    let branches = decode_branches(decoder, "PlannedUnitRun.branches", run.branches())?;
    let partitions = decode_partitions(decoder, run.partitions())?;
    let entries = decoder.table_vector("PlannedUnitRun.servers", run.servers(), |on_server| {
        Ok(Entry {
            key: decoder.name("UnitsOnServer.server", on_server.server())?,
            value: UnitsOnServer {
                units: decoder.non_zero("UnitsOnServer.units", on_server.units())?,
                added: on_server.added(),
            },
        })
    })?;
    Ok(PlannedUnitRun {
        range,
        branches,
        partitions,
        servers: ordered_map("PlannedUnitRun.servers", entries)?,
    })
}

fn encode_range(
    encoder: &mut Encoder<'_>,
    range: PlannedUnitRange,
) -> EncodedUnion<wire::PlannedUnitRange> {
    match range {
        PlannedUnitRange::Single => EncodedUnion::new(
            wire::PlannedUnitRange::SingleUnit,
            wire::SingleUnit::create(encoder.fbb(), &wire::SingleUnitArgs {}),
        ),
        PlannedUnitRange::Partitions { first, last } => EncodedUnion::new(
            wire::PlannedUnitRange::PartitionRange,
            wire::PartitionRange::create(encoder.fbb(), &wire::PartitionRangeArgs { first, last }),
        ),
        PlannedUnitRange::Instances { first, last } => EncodedUnion::new(
            wire::PlannedUnitRange::InstanceRange,
            wire::InstanceRange::create(encoder.fbb(), &wire::InstanceRangeArgs { first, last }),
        ),
    }
}

fn decode_range(
    decoder: Decoder<'_>,
    run: wire::PlannedUnitRun<'_>,
) -> Result<PlannedUnitRange, Report<WireDecodeError>> {
    if let Some(partitions) = run.range_as_partition_range() {
        return Ok(PlannedUnitRange::Partitions {
            first: partitions.first(),
            last: partitions.last(),
        });
    }
    if let Some(instances) = run.range_as_instance_range() {
        return Ok(PlannedUnitRange::Instances {
            first: instances.first(),
            last: instances.last(),
        });
    }
    match run.range_type() {
        wire::PlannedUnitRange::SingleUnit => Ok(PlannedUnitRange::Single),
        undeclared => Err(decoder.unknown_union("PlannedUnitRun.range", undeclared.0)),
    }
}

/// The branches of each parametrizer, in the order of their names.
type ServedBranchesVector<'fbb> = Vector<'fbb, ForwardsUOffset<wire::ServedBranches<'fbb>>>;

fn encode_branches<'fbb>(
    encoder: &mut Encoder<'fbb>,
    field: &'static str,
    branches: &BTreeMap<ParametrizerName, u64>,
) -> Result<WIPOffset<ServedBranchesVector<'fbb>>, Report<WireEncodeError>> {
    encoder.entries(field, branches.len())?;
    let mut tables = Vec::with_capacity(branches.len());
    for (parametrizer, branches) in branches {
        let parametrizer = encoder.text("ServedBranches.parametrizer", parametrizer.as_str())?;
        tables.push(wire::ServedBranches::create(
            encoder.fbb(),
            &wire::ServedBranchesArgs {
                parametrizer: Some(parametrizer),
                branches: *branches,
            },
        ));
        encoder.within_limit(field)?;
    }
    encoder.tables(field, &tables)
}

fn decode_branches<'a>(
    decoder: Decoder<'_>,
    field: &'static str,
    branches: Vector<'a, ForwardsUOffset<wire::ServedBranches<'a>>>,
) -> Result<BTreeMap<ParametrizerName, u64>, Report<WireDecodeError>> {
    let entries = decoder.table_vector(field, branches, |served| {
        Ok(Entry {
            key: decoder.name("ServedBranches.parametrizer", served.parametrizer())?,
            value: served.branches(),
        })
    })?;
    ordered_map(field, entries)
}

/// The partitions of each parametrizer, in the order of their names.
type ReadPartitionsVector<'fbb> = Vector<'fbb, ForwardsUOffset<wire::ReadPartitions<'fbb>>>;

fn encode_partitions<'fbb>(
    encoder: &mut Encoder<'fbb>,
    partitions: &BTreeMap<ParametrizerName, u64>,
) -> Result<WIPOffset<ReadPartitionsVector<'fbb>>, Report<WireEncodeError>> {
    let field = "PlannedUnitRun.partitions";
    encoder.entries(field, partitions.len())?;
    let mut tables = Vec::with_capacity(partitions.len());
    for (parametrizer, partitions) in partitions {
        let parametrizer = encoder.text("ReadPartitions.parametrizer", parametrizer.as_str())?;
        tables.push(wire::ReadPartitions::create(
            encoder.fbb(),
            &wire::ReadPartitionsArgs {
                parametrizer: Some(parametrizer),
                partitions: *partitions,
            },
        ));
        encoder.within_limit(field)?;
    }
    encoder.tables(field, &tables)
}

fn decode_partitions<'a>(
    decoder: Decoder<'_>,
    partitions: Vector<'a, ForwardsUOffset<wire::ReadPartitions<'a>>>,
) -> Result<BTreeMap<ParametrizerName, u64>, Report<WireDecodeError>> {
    let field = "PlannedUnitRun.partitions";
    let entries = decoder.table_vector(field, partitions, |read| {
        Ok(Entry {
            key: decoder.name("ReadPartitions.parametrizer", read.parametrizer())?,
            value: read.partitions(),
        })
    })?;
    ordered_map(field, entries)
}

fn encode_server<'fbb>(
    encoder: &mut Encoder<'fbb>,
    server: &ClusterNodeName,
    room: &PlannedServerRoom,
) -> Result<WIPOffset<wire::AssessedServer<'fbb>>, Report<WireEncodeError>> {
    let server = encoder.text("AssessedServer.server", server.as_str())?;
    let room = match room {
        PlannedServerRoom::Read(room) => EncodedUnion::new(
            wire::PlannedServerRoom::MemoryRoom,
            encode_room(encoder, room)?,
        ),
        PlannedServerRoom::NotRead { reason } => {
            let reason = encoder.text("ServerRoomNotRead.reason", reason)?;
            EncodedUnion::new(
                wire::PlannedServerRoom::ServerRoomNotRead,
                wire::ServerRoomNotRead::create(
                    encoder.fbb(),
                    &wire::ServerRoomNotReadArgs {
                        reason: Some(reason),
                    },
                ),
            )
        }
    };
    Ok(wire::AssessedServer::create(
        encoder.fbb(),
        &wire::AssessedServerArgs {
            server: Some(server),
            room_type: room.discriminant,
            room: Some(room.value),
        },
    ))
}

fn decode_server(
    decoder: Decoder<'_>,
    server: wire::AssessedServer<'_>,
) -> Result<Entry<ClusterNodeName, PlannedServerRoom>, Report<WireDecodeError>> {
    let key = decoder.name("AssessedServer.server", server.server())?;
    if let Some(room) = server.room_as_memory_room() {
        return Ok(Entry {
            key,
            value: PlannedServerRoom::Read(decode_room(decoder, room)?),
        });
    }
    let Some(not_read) = server.room_as_server_room_not_read() else {
        return Err(decoder.unknown_union("AssessedServer.room", server.room_type().0));
    };
    Ok(Entry {
        key,
        value: PlannedServerRoom::NotRead {
            reason: decoder.text("ServerRoomNotRead.reason", not_read.reason())?,
        },
    })
}

fn encode_room<'fbb>(
    encoder: &mut Encoder<'fbb>,
    room: &MemoryRoom,
) -> Result<WIPOffset<wire::MemoryRoom<'fbb>>, Report<WireEncodeError>> {
    let bound = match &room.bound {
        MemoryRoomBound::Data => EncodedUnion::new(
            wire::MemoryRoomBound::DataRoom,
            wire::DataRoom::create(encoder.fbb(), &wire::DataRoomArgs {}),
        ),
        MemoryRoomBound::AvailableRam => EncodedUnion::new(
            wire::MemoryRoomBound::AvailableRamRoom,
            wire::AvailableRamRoom::create(encoder.fbb(), &wire::AvailableRamRoomArgs {}),
        ),
        MemoryRoomBound::ControlGroup(group) => {
            let group = encode_control_group(encoder, group)?;
            EncodedUnion::new(
                wire::MemoryRoomBound::ControlGroupRoom,
                wire::ControlGroupRoom::create(
                    encoder.fbb(),
                    &wire::ControlGroupRoomArgs { group: Some(group) },
                ),
            )
        }
    };
    let missing = encoder.table_vector("MemoryRoom.missing", &room.missing, encode_missing)?;
    Ok(wire::MemoryRoom::create(
        encoder.fbb(),
        &wire::MemoryRoomArgs {
            bytes: room.bytes,
            bound_type: bound.discriminant,
            bound: Some(bound.value),
            missing: Some(missing),
        },
    ))
}

fn decode_room(
    decoder: Decoder<'_>,
    room: wire::MemoryRoom<'_>,
) -> Result<MemoryRoom, Report<WireDecodeError>> {
    let bound = if let Some(bound) = room.bound_as_control_group_room() {
        MemoryRoomBound::ControlGroup(decode_control_group(decoder, bound.group())?)
    } else {
        match room.bound_type() {
            wire::MemoryRoomBound::DataRoom => MemoryRoomBound::Data,
            wire::MemoryRoomBound::AvailableRamRoom => MemoryRoomBound::AvailableRam,
            undeclared => {
                return Err(decoder.unknown_union("MemoryRoom.bound", undeclared.0));
            }
        }
    };
    let missing = decoder.table_vector("MemoryRoom.missing", room.missing(), |missing| {
        decode_missing(decoder, missing)
    })?;
    Ok(MemoryRoom {
        bytes: room.bytes(),
        bound,
        missing,
    })
}

fn encode_control_group<'fbb>(
    encoder: &mut Encoder<'fbb>,
    group: &ControlGroup,
) -> Result<WIPOffset<wire::ControlGroup<'fbb>>, Report<WireEncodeError>> {
    let path = encoder.text("ControlGroup.path", &group.path)?;
    Ok(wire::ControlGroup::create(
        encoder.fbb(),
        &wire::ControlGroupArgs {
            hierarchy: Some(group.hierarchy.into()),
            path: Some(path),
        },
    ))
}

fn decode_control_group(
    decoder: Decoder<'_>,
    group: wire::ControlGroup<'_>,
) -> Result<ControlGroup, Report<WireDecodeError>> {
    Ok(ControlGroup {
        hierarchy: decoder.required_enumeration("ControlGroup.hierarchy", group.hierarchy())?,
        path: decoder.text("ControlGroup.path", group.path())?,
    })
}

fn encode_missing<'fbb>(
    missing: &MissingMemoryFigure,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::MissingMemoryFigure<'fbb>>, Report<WireEncodeError>> {
    let figure = match &missing.figure {
        MemoryFigure::AvailableRam => EncodedUnion::new(
            wire::MemoryFigure::AvailableRamFigure,
            wire::AvailableRamFigure::create(encoder.fbb(), &wire::AvailableRamFigureArgs {}),
        ),
        MemoryFigure::ControlGroups => EncodedUnion::new(
            wire::MemoryFigure::ControlGroupsFigure,
            wire::ControlGroupsFigure::create(encoder.fbb(), &wire::ControlGroupsFigureArgs {}),
        ),
        MemoryFigure::ControlGroupLimit(group) => {
            encode_group_figure(encoder, wire::ControlGroupFigureKind::Limit, group)?
        }
        MemoryFigure::ControlGroupUsage(group) => {
            encode_group_figure(encoder, wire::ControlGroupFigureKind::Usage, group)?
        }
        MemoryFigure::ControlGroupFileCache(group) => {
            encode_group_figure(encoder, wire::ControlGroupFigureKind::FileCache, group)?
        }
    };
    Ok(wire::MissingMemoryFigure::create(
        encoder.fbb(),
        &wire::MissingMemoryFigureArgs {
            figure_type: figure.discriminant,
            figure: Some(figure.value),
            reason: Some(missing.reason.into()),
        },
    ))
}

fn encode_group_figure(
    encoder: &mut Encoder<'_>,
    kind: wire::ControlGroupFigureKind,
    group: &ControlGroup,
) -> Result<EncodedUnion<wire::MemoryFigure>, Report<WireEncodeError>> {
    let group = encode_control_group(encoder, group)?;
    let figure = wire::ControlGroupFigure::create(
        encoder.fbb(),
        &wire::ControlGroupFigureArgs {
            kind: Some(kind),
            group: Some(group),
        },
    );
    Ok(EncodedUnion::new(
        wire::MemoryFigure::ControlGroupFigure,
        figure,
    ))
}

fn decode_missing(
    decoder: Decoder<'_>,
    missing: wire::MissingMemoryFigure<'_>,
) -> Result<MissingMemoryFigure, Report<WireDecodeError>> {
    let figure = if let Some(figure) = missing.figure_as_control_group_figure() {
        let group = decode_control_group(decoder, figure.group())?;
        let field = "ControlGroupFigure.kind";
        match decoder.required(field, figure.kind())? {
            wire::ControlGroupFigureKind::Limit => MemoryFigure::ControlGroupLimit(group),
            wire::ControlGroupFigureKind::Usage => MemoryFigure::ControlGroupUsage(group),
            wire::ControlGroupFigureKind::FileCache => MemoryFigure::ControlGroupFileCache(group),
            undeclared => return Err(undeclared_enum(field, undeclared.0)),
        }
    } else {
        match missing.figure_type() {
            wire::MemoryFigure::AvailableRamFigure => MemoryFigure::AvailableRam,
            wire::MemoryFigure::ControlGroupsFigure => MemoryFigure::ControlGroups,
            undeclared => {
                return Err(decoder.unknown_union("MissingMemoryFigure.figure", undeclared.0));
            }
        }
    };
    Ok(MissingMemoryFigure {
        figure,
        reason: decoder.required_enumeration("MissingMemoryFigure.reason", missing.reason())?,
    })
}

pub(crate) fn encode_crowded<'fbb>(
    crowded: &CrowdedParametrizer,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::CrowdedParametrizer<'fbb>>, Report<WireEncodeError>> {
    let parametrizer = encoder.text(
        "CrowdedParametrizer.parametrizer",
        crowded.parametrizer.as_str(),
    )?;
    Ok(wire::CrowdedParametrizer::create(
        encoder.fbb(),
        &wire::CrowdedParametrizerArgs {
            parametrizer: Some(parametrizer),
            partitions: crowded.partitions.get(),
            max_branches: crowded.max_branches.get(),
        },
    ))
}

pub(crate) fn decode_crowded(
    decoder: Decoder<'_>,
    crowded: wire::CrowdedParametrizer<'_>,
) -> Result<CrowdedParametrizer, Report<WireDecodeError>> {
    let Some(partitions) = NonZeroU16::new(crowded.partitions()) else {
        return Err(Report::new(WireDecodeError::ZeroValue {
            field: "CrowdedParametrizer.partitions",
        }));
    };
    Ok(CrowdedParametrizer {
        parametrizer: decoder.name("CrowdedParametrizer.parametrizer", crowded.parametrizer())?,
        partitions,
        max_branches: decoder
            .non_zero("CrowdedParametrizer.max_branches", crowded.max_branches())?,
    })
}

fn encode_server_shortfall<'fbb>(
    shortfall: &ServerShortfall,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::ServerShortfall<'fbb>>, Report<WireEncodeError>> {
    let server = encoder.text("ServerShortfall.server", shortfall.server.as_str())?;
    let room = encode_room(encoder, &shortfall.room)?;
    let nodes = encoder.table_vector(
        "ServerShortfall.nodes",
        &shortfall.nodes,
        encode_node_shortfall,
    )?;
    Ok(wire::ServerShortfall::create(
        encoder.fbb(),
        &wire::ServerShortfallArgs {
            server: Some(server),
            room: Some(room),
            nodes: Some(nodes),
        },
    ))
}

fn decode_server_shortfall(
    decoder: Decoder<'_>,
    shortfall: wire::ServerShortfall<'_>,
) -> Result<ServerShortfall, Report<WireDecodeError>> {
    Ok(ServerShortfall {
        server: decoder.name("ServerShortfall.server", shortfall.server())?,
        room: decode_room(decoder, shortfall.room())?,
        nodes: decoder.table_vector("ServerShortfall.nodes", shortfall.nodes(), |node| {
            decode_node_shortfall(decoder, node)
        })?,
    })
}

fn encode_node_shortfall<'fbb>(
    shortfall: &NodeShortfall,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::NodeShortfall<'fbb>>, Report<WireEncodeError>> {
    let node = encode_node_ref(encoder, &shortfall.node)?;
    let planned = planned_memory(shortfall.planned);
    let elsewhere = match &shortfall.elsewhere {
        Some(other) => Some(encoder.text("NodeShortfall.elsewhere", other.as_str())?),
        None => None,
    };
    Ok(wire::NodeShortfall::create(
        encoder.fbb(),
        &wire::NodeShortfallArgs {
            node: Some(node),
            units: shortfall.units.get(),
            planned: Some(&planned),
            basis: Some(shortfall.basis.into()),
            elsewhere,
        },
    ))
}

fn decode_node_shortfall(
    decoder: Decoder<'_>,
    shortfall: wire::NodeShortfall<'_>,
) -> Result<NodeShortfall, Report<WireDecodeError>> {
    Ok(NodeShortfall {
        node: decode_node_ref(decoder, shortfall.node())?,
        units: decoder.non_zero("NodeShortfall.units", shortfall.units())?,
        planned: decode_planned_memory(shortfall.planned()),
        basis: decoder.required_enumeration("NodeShortfall.basis", shortfall.basis())?,
        elsewhere: decoder.optional_name("NodeShortfall.elsewhere", shortfall.elsewhere())?,
    })
}

fn encode_awaiting<'fbb>(
    awaiting: &AwaitingMemory,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::AwaitingMemory<'fbb>>, Report<WireEncodeError>> {
    let node = encode_node_ref(encoder, &awaiting.node)?;
    let planned = planned_memory(awaiting.planned);
    Ok(wire::AwaitingMemory::create(
        encoder.fbb(),
        &wire::AwaitingMemoryArgs {
            node: Some(node),
            planned: Some(&planned),
            basis: Some(awaiting.basis.into()),
        },
    ))
}

fn decode_awaiting(
    decoder: Decoder<'_>,
    awaiting: wire::AwaitingMemory<'_>,
) -> Result<AwaitingMemory, Report<WireDecodeError>> {
    Ok(AwaitingMemory {
        node: decode_node_ref(decoder, awaiting.node())?,
        planned: decode_planned_memory(awaiting.planned()),
        basis: decoder.required_enumeration("AwaitingMemory.basis", awaiting.basis())?,
    })
}

#[cfg(test)]
pub(crate) mod tests;
