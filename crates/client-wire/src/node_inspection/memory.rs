//! Encodes what an inspection shows of a live node's memory.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The FlatBuffers boundary for one node's memory reading, or for the reason the node
//!   that answered has none.
//! - **Depends on.** The memory reading vocabulary and session codec bounds.
//! - **Must not know.** Who takes a reading, how it reached the node that answers, or the room its
//!   figures leave, which every reader works out from them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns node memory reading wire encoding")
)]

use error_stack::Report;
use flatbuffers::WIPOffset;
use meticulous::OptionExt as _;
use nervix_models::{
    ClusterNodeIncarnation, ControlGroup, ControlGroupHierarchy, ControlGroupMemory,
    HeldMemoryHolder, HeldMemoryLine, HeldMemoryReport, InspectedNodeMemory, Measured,
    NodeMemoryReading, Timestamp, UnmeasuredReason,
};

use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    wire,
};

wire_enum!(NODE_HELD_MEMORY_HOLDERS: HeldMemoryHolder => wire::NodeHeldMemoryHolder {
    Ingest,
    Buffers,
    Relays,
    WaitingForRoom,
    Deliveries,
    Emitters,
    Generators,
    State,
    Sessions,
    Runs,
    Guests,
    Branches,
});

wire_enum!(NODE_UNMEASURED_REASONS: UnmeasuredReason => wire::NodeUnmeasuredReason {
    NotReported,
    Unreadable,
    NotUnderstood,
    NotTaken,
});

wire_enum!(
    NODE_CONTROL_GROUP_HIERARCHIES: ControlGroupHierarchy => wire::NodeControlGroupHierarchy {
        Unified,
        MemoryController,
    }
);

pub(super) fn encode(
    memory: &InspectedNodeMemory,
    encoder: &mut Encoder<'_>,
) -> Result<EncodedUnion<wire::NodeMemory>, Report<WireEncodeError>> {
    Ok(match memory {
        InspectedNodeMemory::Reported(reading) => EncodedUnion::new(
            wire::NodeMemory::NodeMemoryReading,
            encode_reading(reading, encoder)?,
        ),
        InspectedNodeMemory::Unavailable { reason } => {
            let reason = encoder.text("NodeMemoryUnavailable.reason", reason)?;
            EncodedUnion::new(
                wire::NodeMemory::NodeMemoryUnavailable,
                wire::NodeMemoryUnavailable::create(
                    encoder.fbb(),
                    &wire::NodeMemoryUnavailableArgs {
                        reason: Some(reason),
                    },
                ),
            )
        }
    })
}

pub(crate) fn encode_reading<'fbb>(
    reading: &NodeMemoryReading,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::NodeMemoryReading<'fbb>>, Report<WireEncodeError>> {
    let held = encode_held(&reading.held, encoder)?;
    let available_ram = encode_bytes(reading.available_ram_bytes, encoder);
    let control_groups = match &reading.control_groups {
        Measured::Value(groups) => {
            let groups =
                encoder.table_vector("NodeControlGroups.groups", groups, encode_control_group)?;
            EncodedUnion::new(
                wire::NodeControlGroupsMeasurement::NodeControlGroups,
                wire::NodeControlGroups::create(
                    encoder.fbb(),
                    &wire::NodeControlGroupsArgs {
                        groups: Some(groups),
                    },
                ),
            )
        }
        Measured::Unmeasured(reason) => EncodedUnion::new(
            wire::NodeControlGroupsMeasurement::NodeUnmeasured,
            unmeasured(*reason, encoder),
        ),
    };
    Ok(wire::NodeMemoryReading::create(
        encoder.fbb(),
        &wire::NodeMemoryReadingArgs {
            incarnation: Some(reading.incarnation.get()),
            observed_at: Some(reading.observed_at.unix_nanos()),
            held: Some(held),
            data_limit: Some(reading.data_limit_bytes.get()),
            available_ram_type: available_ram.discriminant,
            available_ram: Some(available_ram.value),
            control_groups_type: control_groups.discriminant,
            control_groups: Some(control_groups.value),
        },
    ))
}

fn encode_held<'fbb>(
    report: &HeldMemoryReport,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::NodeHeldMemoryReport<'fbb>>, Report<WireEncodeError>> {
    let lines = encoder.table_vector(
        "NodeHeldMemoryReport.lines",
        &report.lines,
        |line, encoder| {
            Ok(wire::NodeHeldMemoryLine::create(
                encoder.fbb(),
                &wire::NodeHeldMemoryLineArgs {
                    holder: Some(line.holder.into()),
                    bytes: Some(line.bytes),
                },
            ))
        },
    )?;
    Ok(wire::NodeHeldMemoryReport::create(
        encoder.fbb(),
        &wire::NodeHeldMemoryReportArgs {
            total: Some(report.total_bytes),
            lines: Some(lines),
        },
    ))
}

fn encode_control_group<'fbb>(
    memory: &ControlGroupMemory,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::NodeControlGroupMemory<'fbb>>, Report<WireEncodeError>> {
    let path = encoder.text("NodeControlGroupMemory.path", &memory.group.path)?;
    let limit = encode_bytes(memory.limit_bytes, encoder);
    let used = encode_bytes(memory.used_bytes, encoder);
    let file_cache = encode_bytes(memory.file_cache_bytes, encoder);
    Ok(wire::NodeControlGroupMemory::create(
        encoder.fbb(),
        &wire::NodeControlGroupMemoryArgs {
            hierarchy: Some(memory.group.hierarchy.into()),
            path: Some(path),
            limit_type: limit.discriminant,
            limit: Some(limit.value),
            used_type: used.discriminant,
            used: Some(used.value),
            file_cache_type: file_cache.discriminant,
            file_cache: Some(file_cache.value),
        },
    ))
}

fn encode_bytes(
    figure: Measured<u64>,
    encoder: &mut Encoder<'_>,
) -> EncodedUnion<wire::NodeBytesMeasurement> {
    match figure {
        Measured::Value(bytes) => EncodedUnion::new(
            wire::NodeBytesMeasurement::NodeMeasuredBytes,
            wire::NodeMeasuredBytes::create(
                encoder.fbb(),
                &wire::NodeMeasuredBytesArgs { bytes: Some(bytes) },
            ),
        ),
        Measured::Unmeasured(reason) => EncodedUnion::new(
            wire::NodeBytesMeasurement::NodeUnmeasured,
            unmeasured(reason, encoder),
        ),
    }
}

fn unmeasured<'fbb>(
    reason: UnmeasuredReason,
    encoder: &mut Encoder<'fbb>,
) -> WIPOffset<wire::NodeUnmeasured<'fbb>> {
    wire::NodeUnmeasured::create(
        encoder.fbb(),
        &wire::NodeUnmeasuredArgs {
            reason: Some(reason.into()),
        },
    )
}

pub(super) fn decode(
    decoder: Decoder<'_>,
    row: wire::NodeInspectionRow<'_>,
) -> Result<Option<InspectedNodeMemory>, Report<WireDecodeError>> {
    match row.memory_type() {
        wire::NodeMemory::NONE => Ok(None),
        wire::NodeMemory::NodeMemoryReading => {
            let reading = row
                .memory_as_node_memory_reading()
                .assured("the verified memory union carries a reading");
            Ok(Some(InspectedNodeMemory::Reported(decode_reading(
                decoder, reading,
            )?)))
        }
        wire::NodeMemory::NodeMemoryUnavailable => {
            let unavailable = row
                .memory_as_node_memory_unavailable()
                .assured("the verified memory union carries a reason");
            Ok(Some(InspectedNodeMemory::Unavailable {
                reason: decoder.text("NodeMemoryUnavailable.reason", unavailable.reason())?,
            }))
        }
        unknown => Err(decoder.unknown_union("NodeInspectionRow.memory", unknown.0)),
    }
}

pub(crate) fn decode_reading(
    decoder: Decoder<'_>,
    reading: wire::NodeMemoryReading<'_>,
) -> Result<NodeMemoryReading, Report<WireDecodeError>> {
    let incarnation = decoder.required("NodeMemoryReading.incarnation", reading.incarnation())?;
    let observed_at = decoder.required("NodeMemoryReading.observed_at", reading.observed_at())?;
    let data_limit = decoder.required("NodeMemoryReading.data_limit", reading.data_limit())?;
    let available_ram_bytes = MeasuredBytes {
        measured: reading.available_ram_as_node_measured_bytes(),
        unmeasured: reading.available_ram_as_node_unmeasured(),
        kind: reading.available_ram_type(),
    }
    .decode(decoder)?;
    let control_groups = match reading.control_groups_type() {
        wire::NodeControlGroupsMeasurement::NodeControlGroups => {
            let groups = reading
                .control_groups_as_node_control_groups()
                .assured("the verified control-groups union carries groups");
            Measured::Value(decoder.table_vector(
                "NodeControlGroups.groups",
                groups.groups(),
                |memory| decode_control_group(decoder, memory),
            )?)
        }
        wire::NodeControlGroupsMeasurement::NodeUnmeasured => {
            let unmeasured = reading
                .control_groups_as_node_unmeasured()
                .assured("the verified control-groups union carries a reason");
            Measured::Unmeasured(decode_reason(decoder, unmeasured)?)
        }
        unknown => {
            return Err(decoder.unknown_union("NodeMemoryReading.control_groups", unknown.0));
        }
    };
    Ok(NodeMemoryReading {
        incarnation: ClusterNodeIncarnation::new(incarnation),
        observed_at: Timestamp::from_unix_nanos(observed_at),
        held: decode_held(decoder, reading.held())?,
        data_limit_bytes: decoder.non_zero("NodeMemoryReading.data_limit", data_limit)?,
        available_ram_bytes,
        control_groups,
    })
}

fn decode_held(
    decoder: Decoder<'_>,
    report: wire::NodeHeldMemoryReport<'_>,
) -> Result<HeldMemoryReport, Report<WireDecodeError>> {
    let lines = decoder.table_vector("NodeHeldMemoryReport.lines", report.lines(), |line| {
        Ok(HeldMemoryLine {
            holder: decoder.required_enumeration("NodeHeldMemoryLine.holder", line.holder())?,
            bytes: decoder.required("NodeHeldMemoryLine.bytes", line.bytes())?,
        })
    })?;
    Ok(HeldMemoryReport {
        total_bytes: decoder.required("NodeHeldMemoryReport.total", report.total())?,
        lines,
    })
}

fn decode_control_group(
    decoder: Decoder<'_>,
    memory: wire::NodeControlGroupMemory<'_>,
) -> Result<ControlGroupMemory, Report<WireDecodeError>> {
    let limit_bytes = MeasuredBytes {
        measured: memory.limit_as_node_measured_bytes(),
        unmeasured: memory.limit_as_node_unmeasured(),
        kind: memory.limit_type(),
    }
    .decode(decoder)?;
    let used_bytes = MeasuredBytes {
        measured: memory.used_as_node_measured_bytes(),
        unmeasured: memory.used_as_node_unmeasured(),
        kind: memory.used_type(),
    }
    .decode(decoder)?;
    let file_cache_bytes = MeasuredBytes {
        measured: memory.file_cache_as_node_measured_bytes(),
        unmeasured: memory.file_cache_as_node_unmeasured(),
        kind: memory.file_cache_type(),
    }
    .decode(decoder)?;
    Ok(ControlGroupMemory {
        group: ControlGroup {
            hierarchy: decoder
                .required_enumeration("NodeControlGroupMemory.hierarchy", memory.hierarchy())?,
            path: decoder.text("NodeControlGroupMemory.path", memory.path())?,
        },
        limit_bytes,
        used_bytes,
        file_cache_bytes,
    })
}

/// One field of the union that carries a figure or why there is none, as its table reads it.
struct MeasuredBytes<'frame> {
    measured: Option<wire::NodeMeasuredBytes<'frame>>,
    unmeasured: Option<wire::NodeUnmeasured<'frame>>,
    kind: wire::NodeBytesMeasurement,
}

impl MeasuredBytes<'_> {
    fn decode(self, decoder: Decoder<'_>) -> Result<Measured<u64>, Report<WireDecodeError>> {
        if let Some(measured) = self.measured {
            let bytes = decoder.required("NodeMeasuredBytes.bytes", measured.bytes())?;
            return Ok(Measured::Value(bytes));
        }
        if let Some(unmeasured) = self.unmeasured {
            return Ok(Measured::Unmeasured(decode_reason(decoder, unmeasured)?));
        }
        Err(decoder.unknown_union("NodeBytesMeasurement", self.kind.0))
    }
}

fn decode_reason(
    decoder: Decoder<'_>,
    unmeasured: wire::NodeUnmeasured<'_>,
) -> Result<UnmeasuredReason, Report<WireDecodeError>> {
    decoder.required_enumeration("NodeUnmeasured.reason", unmeasured.reason())
}
