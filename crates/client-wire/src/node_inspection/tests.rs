//! Whole-value properties and canonical fixtures for typed node inspections.
//!
//! Layer: test harness.
//! - **Owns.** Round trips comparing every bit of the observed nodes and committed records.
//! - **Depends on.** Existing wire fixtures, node record generators and the node codec.
//! - **Must not know.** Cluster observation, placement or VM evaluation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the node inspection boundary")
)]

use flatbuffers::FlatBufferBuilder;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{
    ControlGroup, ControlGroupHierarchy, ControlGroupMemory, HeldMemoryHolder, HeldMemoryLine,
    HeldMemoryReport, InspectedNodeMemory, Measured, NodeMemoryReading, SessionNestingDepth,
    UnmeasuredReason,
};

use super::{
    memory::{NODE_CONTROL_GROUP_HIERARCHIES, NODE_HELD_MEMORY_HOLDERS, NODE_UNMEASURED_REASONS},
    *,
};
use crate::{
    CommandDisposition, Reply, ReplyBody, ReplyDelivery, SessionLimitSettings,
    tests::{
        fixtures::{
            checked, decode_error, limits, name, non_zero, request, round_trip_reply, settings,
            size,
        },
        samples::command_outcome,
    },
};

/// What the first row holds, one figure for each kind of holder in the report's order. The length is
/// the number of kinds, so a new kind does not compile until the sample gives it a figure.
const HELD_BYTES: [u64; HeldMemoryHolder::ALL.len()] =
    [0, 1, u64::MAX, 3, 4, 5, 6, 7, 8, 9, 10, 11];

/// One GPU of each kind: a whole card, a divided one whose first two partitions share a GPU
/// instance, a chip that works in the server's RAM, and a card the driver says little about.
fn example_gpus() -> GpuDevices {
    let model = PropertyText::new("Example GPU").assured("the fixture holds valid property text");
    let card = |uuid: &str| {
        Detected::Value(GpuUuid::parse(uuid).assured("the fixture holds a GPU identifier"))
    };
    let partition = |uuid: &str, instance: u32, bytes: u64| GpuPartition {
        uuid: Detected::Value(
            GpuPartitionUuid::parse(uuid).assured("the fixture holds a partition identifier"),
        ),
        instance: Detected::Value(instance),
        memory_bytes: Detected::Value(non_zero(bytes)),
    };
    let partitions = GpuPartitions::try_from(vec![
        partition(
            "MIG-00000000-0000-0000-0000-000000000001",
            1,
            21_474_836_480,
        ),
        partition(
            "MIG-00000000-0000-0000-0000-000000000002",
            1,
            21_474_836_480,
        ),
        GpuPartition {
            uuid: Detected::Undetected(UndetectedReason::NotReported),
            instance: Detected::Undetected(UndetectedReason::QueryFailed),
            memory_bytes: Detected::Undetected(UndetectedReason::DriverUnavailable),
        },
    ])
    .assured("three partitions are in bounds");
    GpuDevices::try_from(vec![
        GpuDevice {
            model: Detected::Value(model.clone()),
            uuid: card("GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77"),
            memory: GpuMemory::Dedicated {
                bytes: Detected::Value(NonZeroU64::MAX),
            },
        },
        GpuDevice {
            model: Detected::Value(model.clone()),
            uuid: card("GPU-ffffffff-ffff-ffff-ffff-ffffffffffff"),
            memory: GpuMemory::Partitioned {
                bytes: Detected::Value(non_zero(42_949_672_960)),
                partitions: Detected::Value(partitions),
            },
        },
        GpuDevice {
            model: Detected::Value(model),
            uuid: card("GPU-00000000-0000-0000-0000-000000000003"),
            memory: GpuMemory::HostRam,
        },
        GpuDevice {
            model: Detected::Undetected(UndetectedReason::NotReported),
            uuid: Detected::Undetected(UndetectedReason::NotReported),
            memory: GpuMemory::Partitioned {
                bytes: Detected::Undetected(UndetectedReason::QueryFailed),
                partitions: Detected::Undetected(UndetectedReason::ExceedsRecordBound),
            },
        },
    ])
    .assured("four devices are in bounds")
}

/// A reading with every figure of one group, and with no figure of the group above it.
pub(crate) fn example_reading() -> NodeMemoryReading {
    let group = |hierarchy, path: &str| ControlGroup {
        hierarchy,
        path: path.to_string(),
    };
    NodeMemoryReading {
        incarnation: ClusterNodeIncarnation::new(u64::MAX),
        observed_at: Timestamp::from_unix_nanos(1_798_394_938_123_456_789),
        held: HeldMemoryReport {
            total_bytes: u64::MAX,
            lines: HeldMemoryHolder::ALL
                .into_iter()
                .zip(HELD_BYTES)
                .map(|(holder, bytes)| HeldMemoryLine { holder, bytes })
                .collect(),
        },
        data_limit_bytes: NonZeroU64::MAX,
        available_ram_bytes: Measured::Value(42_949_672_960),
        control_groups: Measured::Value(vec![
            ControlGroupMemory {
                group: group(ControlGroupHierarchy::Unified, "/orders/Δ server"),
                limit_bytes: Measured::Value(8_589_934_592),
                used_bytes: Measured::Value(7_516_192_768),
                file_cache_bytes: Measured::Value(0),
            },
            ControlGroupMemory {
                group: group(ControlGroupHierarchy::MemoryController, "/orders"),
                limit_bytes: Measured::Unmeasured(UnmeasuredReason::Unreadable),
                used_bytes: Measured::Unmeasured(UnmeasuredReason::NotReported),
                file_cache_bytes: Measured::Unmeasured(UnmeasuredReason::NotUnderstood),
            },
        ]),
    }
}

/// A reading of a node that got to none of the kernel's figures.
pub(crate) fn example_reading_of_data_alone() -> NodeMemoryReading {
    NodeMemoryReading {
        incarnation: ClusterNodeIncarnation::new(4),
        observed_at: Timestamp::from_unix_nanos(-1),
        held: HeldMemoryReport {
            total_bytes: 0,
            lines: Vec::new(),
        },
        data_limit_bytes: NonZeroU64::MIN,
        available_ram_bytes: Measured::Unmeasured(UnmeasuredReason::NotTaken),
        control_groups: Measured::Unmeasured(UnmeasuredReason::NotTaken),
    }
}

pub(crate) fn example() -> NodeInspection {
    let text =
        |value: &str| PropertyText::new(value).assured("the fixture holds valid property text");
    NodeInspection {
        nodes: vec![
            NodeInspectionRow {
                name: name("node-1"),
                live: true,
                voter: true,
                cordoned: false,
                terminating: false,
                lost: None,
                record: Some(NodeInspectionRecord {
                    revision: u64::MAX,
                    incarnation: ClusterNodeIncarnation::new(u64::MAX - 1),
                    cpu_count: NonZeroU64::new(24),
                    memory_limit: None,
                    host_memory: NonZeroU64::new(68_719_476_736),
                    properties: NodeProperties {
                        architecture: text("x86_64"),
                        cpu_model: Detected::Undetected(UndetectedReason::NotReported),
                        gpus: GpuInventory::Devices {
                            devices: example_gpus(),
                            driver: Detected::Value(text("550.54.15")),
                        },
                        onnx: OnnxRuntime {
                            version: Detected::Value(text("1.30.0")),
                            providers: Detected::Value(
                                ExecutionProviders::try_from(vec![
                                    text("CUDAExecutionProvider"),
                                    text("CPUExecutionProvider"),
                                ])
                                .assured("the example providers fit the list"),
                            ),
                            cuda: CudaProviderRegistration::Registered,
                        },
                    },
                    tags: NodeTags::from_assignments(["owner=Data Δ=Ops", "zone=eu"])
                        .assured("the fixture tags are distinct and printable"),
                }),
                memory: Some(InspectedNodeMemory::Reported(example_reading())),
            },
            NodeInspectionRow {
                name: name("node-2"),
                live: true,
                voter: false,
                cordoned: true,
                terminating: true,
                lost: None,
                record: None,
                memory: Some(InspectedNodeMemory::Unavailable {
                    reason: "the node left before it answered".to_string(),
                }),
            },
            NodeInspectionRow {
                name: name("node-3"),
                live: false,
                voter: true,
                cordoned: false,
                terminating: false,
                lost: Some(NodeLoss {
                    incarnation: ClusterNodeIncarnation::new(u64::MAX),
                    since: Timestamp::from_unix_nanos(1_790_000_000_123_456_789),
                    term: 5,
                }),
                record: None,
                memory: None,
            },
            NodeInspectionRow {
                name: name("node-4"),
                live: true,
                voter: true,
                cordoned: false,
                terminating: false,
                lost: None,
                record: None,
                memory: Some(InspectedNodeMemory::Reported(
                    example_reading_of_data_alone(),
                )),
            },
        ],
    }
}

fn reply(inspection: NodeInspection, message: String) -> Reply {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.message = message;
    outcome.node_inspection = Some(Box::new(inspection));
    Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    }
}

fn round_trip(inspection: NodeInspection, message: String) {
    let reply = reply(inspection, message);
    assert_eq!(round_trip_reply(&reply), reply);
}

#[test]
fn the_projection_names_every_holder_of_held_memory_with_its_bytes() {
    let projection = node_inspection_json(&example());
    let expected = concat!(
        r#""held":{"total_bytes":18446744073709551615,"lines":["#,
        r#"{"holder":"Ingest","bytes":0},"#,
        r#"{"holder":"Buffers","bytes":1},"#,
        r#"{"holder":"Relays","bytes":18446744073709551615},"#,
        r#"{"holder":"WaitingForRoom","bytes":3},"#,
        r#"{"holder":"Deliveries","bytes":4},"#,
        r#"{"holder":"Emitters","bytes":5},"#,
        r#"{"holder":"Generators","bytes":6},"#,
        r#"{"holder":"State","bytes":7},"#,
        r#"{"holder":"Sessions","bytes":8},"#,
        r#"{"holder":"Runs","bytes":9},"#,
        r#"{"holder":"Guests","bytes":10},"#,
        r#"{"holder":"Branches","bytes":11}]}"#,
    );
    assert!(projection.contains(expected), "{projection}");
}

#[test]
fn the_projection_lists_each_physical_memory_of_a_server_once() {
    let projection: serde_json::Value = serde_json::from_str(&node_inspection_json(&example()))
        .assured("the projection is one JSON document");
    assert_eq!(
        projection["nodes"][0]["record"]["physical_memory"],
        serde_json::json!([
            {"id": "host", "class": "host", "total_bytes": 68_719_476_736_u64},
            {
                "id": "GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77",
                "class": "gpu",
                "total_bytes": u64::MAX,
            },
            {
                "id": "GPU-ffffffff-ffff-ffff-ffff-ffffffffffff/gi1",
                "class": "gpu",
                "total_bytes": 21_474_836_480_u64,
            },
        ]),
        "two partitions of one GPU instance share its memory, and the third GPU works in the \
         server's RAM"
    );
    assert_eq!(
        projection["nodes"][0]["memory"]["Reported"]["room"]["bound"],
        "Data"
    );
}

/// `SessionNestingDepth::MINIMUM` is the depth every structure of the protocol that does not nest
/// itself stays within. The identifier of a partition is the deepest table of this one, at 13.
#[test]
fn a_node_inspection_fits_the_smallest_nesting_depth_a_session_announces() {
    let shallow = checked(SessionLimitSettings {
        nesting_depth: size(SessionNestingDepth::MINIMUM),
        ..settings()
    });
    let reply = reply(example(), "every kind of memory".to_string());
    let delivery = reply
        .encode(&shallow)
        .assured("the example fits the default frame");
    let ReplyDelivery::Frame(frame) = delivery else {
        panic!("a reply below the frame limit is delivered in one frame");
    };
    frame
        .verify(&shallow)
        .assured("no table of the example nests deeper than the smallest announced depth");
}

#[test]
fn node_inspection_formats_and_detection_states_keep_the_typed_result() {
    let example = example();
    round_trip(example.clone(), "readable node preview".to_string());
    round_trip(example.clone(), node_inspection_json(&example));

    let mut example = example;
    for &reason in NODE_UNDETECTED_REASONS {
        let record = example.nodes[0]
            .record
            .as_mut()
            .assured("the first row has its committed record");
        record.properties.gpus = GpuInventory::Undetected(reason);
        record.properties.onnx.version = Detected::Undetected(reason);
        record.properties.onnx.providers = Detected::Undetected(reason);
        round_trip(example.clone(), "undetected".to_string());

        for memory in [
            GpuMemory::Dedicated {
                bytes: Detected::Undetected(reason),
            },
            GpuMemory::Partitioned {
                bytes: Detected::Undetected(reason),
                partitions: Detected::Undetected(reason),
            },
            GpuMemory::Partitioned {
                bytes: Detected::Undetected(reason),
                partitions: Detected::Value(
                    GpuPartitions::try_from(vec![GpuPartition {
                        uuid: Detected::Undetected(reason),
                        instance: Detected::Undetected(reason),
                        memory_bytes: Detected::Undetected(reason),
                    }])
                    .assured("one partition is in bounds"),
                ),
            },
        ] {
            let record = example.nodes[0]
                .record
                .as_mut()
                .assured("the first row has its committed record");
            record.properties.gpus = GpuInventory::Devices {
                devices: GpuDevices::try_from(vec![GpuDevice {
                    model: Detected::Undetected(reason),
                    uuid: Detected::Undetected(reason),
                    memory,
                }])
                .assured("one device is in bounds"),
                driver: Detected::Undetected(reason),
            };
            round_trip(example.clone(), "an undetected GPU".to_string());
        }
    }
    for &cuda in NODE_CUDA_REGISTRATIONS {
        let record = example.nodes[0]
            .record
            .as_mut()
            .assured("the first row has its committed record");
        record.properties.gpus = GpuInventory::NoDevice;
        record.properties.onnx = OnnxRuntime {
            version: Detected::Undetected(UndetectedReason::QueryFailed),
            providers: Detected::Undetected(UndetectedReason::NotReported),
            cuda,
        };
        round_trip(example.clone(), "loaded ONNX Runtime".to_string());
    }
}

#[test]
fn a_memory_reading_keeps_every_holder_hierarchy_and_reason() {
    let mut example = example();
    let mut round_trip_reading = |reading: NodeMemoryReading| {
        example.nodes[0].memory = Some(InspectedNodeMemory::Reported(reading));
        round_trip(example.clone(), "one reading".to_string());
    };
    for &holder in NODE_HELD_MEMORY_HOLDERS {
        round_trip_reading(NodeMemoryReading {
            held: HeldMemoryReport {
                total_bytes: 0,
                lines: vec![HeldMemoryLine { holder, bytes: 0 }],
            },
            ..example_reading_of_data_alone()
        });
    }
    round_trip_reading(NodeMemoryReading {
        held: HeldMemoryReport {
            total_bytes: 7,
            lines: Vec::new(),
        },
        control_groups: Measured::Value(Vec::new()),
        ..example_reading_of_data_alone()
    });
    for &reason in NODE_UNMEASURED_REASONS {
        round_trip_reading(NodeMemoryReading {
            available_ram_bytes: Measured::Unmeasured(reason),
            control_groups: Measured::Unmeasured(reason),
            ..example_reading()
        });
        for &hierarchy in NODE_CONTROL_GROUP_HIERARCHIES {
            round_trip_reading(NodeMemoryReading {
                control_groups: Measured::Value(vec![ControlGroupMemory {
                    group: ControlGroup {
                        hierarchy,
                        path: String::new(),
                    },
                    limit_bytes: Measured::Unmeasured(reason),
                    used_bytes: Measured::Unmeasured(reason),
                    file_cache_bytes: Measured::Unmeasured(reason),
                }]),
                ..example_reading()
            });
        }
    }
}

/// A reading that does not say which run took it, when, or how much the node may hold describes
/// nothing a reader can use.
#[test]
fn a_memory_reading_without_its_run_time_or_limit_is_refused() {
    let complete = ReadingFields {
        incarnation: Some(5),
        observed_at: Some(0),
        data_limit: Some(1),
    };
    let reading = decoded_reading(complete).assured("every field of the reading is present");
    assert_eq!(reading.incarnation, ClusterNodeIncarnation::new(5));
    for (fields, refusal) in [
        (
            ReadingFields {
                incarnation: None,
                ..complete
            },
            WireDecodeError::MissingField {
                field: "NodeMemoryReading.incarnation",
            },
        ),
        (
            ReadingFields {
                observed_at: None,
                ..complete
            },
            WireDecodeError::MissingField {
                field: "NodeMemoryReading.observed_at",
            },
        ),
        (
            ReadingFields {
                data_limit: None,
                ..complete
            },
            WireDecodeError::MissingField {
                field: "NodeMemoryReading.data_limit",
            },
        ),
        (
            ReadingFields {
                data_limit: Some(0),
                ..complete
            },
            WireDecodeError::ZeroValue {
                field: "NodeMemoryReading.data_limit",
            },
        ),
    ] {
        assert_eq!(decode_error(decoded_reading(fields)), refusal);
    }
}

/// The fields of a reading that a peer could leave out.
#[derive(Clone, Copy)]
struct ReadingFields {
    incarnation: Option<u64>,
    observed_at: Option<i64>,
    data_limit: Option<u64>,
}

/// The reading that a table with these fields and nothing held decodes into.
fn decoded_reading(fields: ReadingFields) -> Result<NodeMemoryReading, Report<WireDecodeError>> {
    let mut builder = FlatBufferBuilder::new();
    let lines = builder.create_vector::<WIPOffset<wire::NodeHeldMemoryLine<'_>>>(&[]);
    let held = wire::NodeHeldMemoryReport::create(
        &mut builder,
        &wire::NodeHeldMemoryReportArgs {
            total: Some(0),
            lines: Some(lines),
        },
    );
    let unread = wire::NodeUnmeasured::create(
        &mut builder,
        &wire::NodeUnmeasuredArgs {
            reason: Some(wire::NodeUnmeasuredReason::NotTaken),
        },
    )
    .as_union_value();
    let reading = wire::NodeMemoryReading::create(
        &mut builder,
        &wire::NodeMemoryReadingArgs {
            incarnation: fields.incarnation,
            observed_at: fields.observed_at,
            held: Some(held),
            data_limit: fields.data_limit,
            available_ram_type: wire::NodeBytesMeasurement::NodeUnmeasured,
            available_ram: Some(unread),
            control_groups_type: wire::NodeControlGroupsMeasurement::NodeUnmeasured,
            control_groups: Some(unread),
        },
    );
    builder.finish_minimal(reading);
    let reading = flatbuffers::root::<wire::NodeMemoryReading<'_>>(builder.finished_data())
        .assured("the fixture wrote one reading table");
    memory::decode_reading(Decoder::new(&limits()), reading)
}

/// A card is named by the identifier its driver gives it, so text of any other form names nothing.
#[test]
fn text_that_is_no_gpu_identifier_names_no_card() {
    for (text, refused) in [
        ("GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77", false),
        ("MIG-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77", true),
        ("GPU-00000000-0000-0000-0000-000000000000", true),
        ("0", true),
    ] {
        let mut builder = FlatBufferBuilder::new();
        let value = builder.create_string(text);
        let detected = wire::NodeDetectedText::create(
            &mut builder,
            &wire::NodeDetectedTextArgs { value: Some(value) },
        );
        builder.finish_minimal(detected);
        let detected = flatbuffers::root::<wire::NodeDetectedText<'_>>(builder.finished_data())
            .assured("the fixture wrote one text table");
        let decoded = decode_identifier(
            Decoder::new(&limits()),
            Some(detected),
            None,
            wire::NodeTextDetection::NodeDetectedText,
            GpuUuid::parse,
        );
        if refused {
            assert_eq!(
                decode_error(decoded),
                WireDecodeError::InvalidValue {
                    field: "NodeDetectedText.value",
                    kind: "GPU or GPU partition identifier",
                },
                "{text}"
            );
            continue;
        }
        let identifier = decoded.assured("the text is a GPU identifier");
        assert_eq!(
            identifier.value().map(GpuUuid::to_string).as_deref(),
            Some(text)
        );
    }
}

#[test]
fn a_loss_without_its_run_time_or_term_is_refused() {
    let complete = wire::NodeLossArgs {
        incarnation: Some(0),
        since: Some(0),
        term: Some(0),
    };
    assert_eq!(
        decoded_loss(&complete).assured("every field of the loss is present"),
        NodeLoss {
            incarnation: ClusterNodeIncarnation::new(0),
            since: Timestamp::from_unix_nanos(0),
            term: 0,
        }
    );
    let without_run = wire::NodeLossArgs {
        incarnation: None,
        ..complete
    };
    let without_time = wire::NodeLossArgs {
        since: None,
        ..complete
    };
    let without_term = wire::NodeLossArgs {
        term: None,
        ..complete
    };
    for (args, field) in [
        (without_run, "NodeLoss.incarnation"),
        (without_time, "NodeLoss.since"),
        (without_term, "NodeLoss.term"),
    ] {
        assert_eq!(
            decode_error(decoded_loss(&args)),
            WireDecodeError::MissingField { field }
        );
    }
}

/// The loss a table written from `args` decodes into.
fn decoded_loss(args: &wire::NodeLossArgs) -> Result<NodeLoss, Report<WireDecodeError>> {
    let mut builder = FlatBufferBuilder::new();
    let loss = wire::NodeLoss::create(&mut builder, args);
    builder.finish_minimal(loss);
    let loss = flatbuffers::root::<wire::NodeLoss<'_>>(builder.finished_data())
        .assured("the fixture wrote one loss table");
    decode_loss(Decoder::new(&limits()), loss)
}

#[test]
fn bolero_node_inspection_preserves_every_committed_and_observed_fact() {
    bolero::check!()
        .with_type::<[u8; 1024]>()
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(&input[4..], Domain::Vocabulary);
            let count = usize::from(input[0] % 4);
            let mut nodes = Vec::with_capacity(count);
            for (index, flags) in input[1..].iter().copied().take(count).enumerate() {
                let record = if flags & 16 == 0 {
                    Some(arbitrary.committed_node_record().into())
                } else {
                    None
                };
                let lost = if flags & 32 == 0 {
                    None
                } else {
                    Some(arbitrary.node_loss())
                };
                let memory = if flags & 64 == 0 {
                    None
                } else {
                    Some(arbitrary.inspected_node_memory())
                };
                nodes.push(NodeInspectionRow {
                    name: name(&format!("node-{index}")),
                    live: flags & 1 != 0,
                    voter: flags & 2 != 0,
                    cordoned: flags & 4 != 0,
                    terminating: flags & 8 != 0,
                    lost,
                    record,
                    memory,
                });
            }
            round_trip(NodeInspection { nodes }, "node inspection".to_string());
        });
}
