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

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody,
    tests::{
        fixtures::{decode_error, limits, name, request, round_trip_reply},
        samples::command_outcome,
    },
};

/// What the first row holds, one figure for each kind of holder in the report's order. The length is
/// the number of kinds, so a new kind does not compile until the sample gives it a figure.
const HELD_BYTES: [u64; HeldMemoryHolder::ALL.len()] =
    [0, 1, u64::MAX, 3, 4, 5, 6, 7, 8, 9, 10, 11];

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
                    cpu_count: NonZeroU64::new(24),
                    memory_limit: None,
                    properties: NodeProperties {
                        architecture: text("x86_64"),
                        cpu_model: Detected::Undetected(UndetectedReason::NotReported),
                        gpus: GpuInventory::Devices {
                            devices: GpuDevices::try_from(vec![GpuDevice {
                                model: Detected::Value(text("Example GPU")),
                                memory_bytes: Detected::Value(NonZeroU64::MAX),
                            }])
                            .assured("a single device is in bounds"),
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
                held_memory: Some(NodeHeldMemory::Reported(HeldMemoryReport {
                    total_bytes: u64::MAX,
                    lines: HeldMemoryHolder::ALL
                        .into_iter()
                        .zip(HELD_BYTES)
                        .map(|(holder, bytes)| HeldMemoryLine { holder, bytes })
                        .collect(),
                })),
            },
            NodeInspectionRow {
                name: name("node-2"),
                live: true,
                voter: false,
                cordoned: true,
                terminating: true,
                lost: None,
                record: None,
                held_memory: Some(NodeHeldMemory::Unavailable {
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
                held_memory: None,
            },
        ],
    }
}

fn round_trip(inspection: NodeInspection, message: String) {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.message = message;
    outcome.node_inspection = Some(Box::new(inspection));
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    assert_eq!(round_trip_reply(&reply), reply);
}

#[test]
fn the_projection_names_every_holder_of_held_memory_with_its_bytes() {
    let projection = node_inspection_json(&example());
    let expected = concat!(
        r#""held_memory":{"Reported":{"total_bytes":18446744073709551615,"lines":["#,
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
        r#"{"holder":"Branches","bytes":11}]}}"#,
    );
    assert!(projection.contains(expected), "{projection}");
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
    }
    for &holder in NODE_HELD_MEMORY_HOLDERS {
        example.nodes[0].held_memory = Some(NodeHeldMemory::Reported(HeldMemoryReport {
            total_bytes: 0,
            lines: vec![HeldMemoryLine { holder, bytes: 0 }],
        }));
        round_trip(example.clone(), "one kind of holder".to_string());
    }
    example.nodes[0].held_memory = Some(NodeHeldMemory::Reported(HeldMemoryReport {
        total_bytes: 7,
        lines: Vec::new(),
    }));
    round_trip(example.clone(), "a report without lines".to_string());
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
    bolero::check!().with_type::<[u8; 512]>().for_each(|input| {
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
            let held_memory = if flags & 64 == 0 {
                None
            } else {
                Some(arbitrary.node_held_memory())
            };
            nodes.push(NodeInspectionRow {
                name: name(&format!("node-{index}")),
                live: flags & 1 != 0,
                voter: flags & 2 != 0,
                cordoned: flags & 4 != 0,
                terminating: flags & 8 != 0,
                lost,
                record,
                held_memory,
            });
        }
        round_trip(NodeInspection { nodes }, "node inspection".to_string());
    });
}
