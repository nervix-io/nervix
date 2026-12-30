//! Examples, whole-value properties and refusals of memory plans and the warnings they raise.
//!
//! Layer: test harness.
//! - **Owns.** Round trips of plans and warnings that hold every variant of theirs, and the current
//!   decoder refusals.
//! - **Depends on.** Production codecs, current tables and bounded plan generation.
//! - **Must not know.** How a graph is planned, where a room was read, or how a warning is worded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the memory plan boundary")
)]

use std::num::NonZeroU64;

use flatbuffers::{FlatBufferBuilder, UnionWIPOffset};
use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{
    ControlGroupHierarchy, ModelKind, ModelName, NodeRef, TransactionInspection,
    TransactionLifecycle, UnmeasuredReason,
};

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody, ReplyDelivery, ServerFrame, ServerMessage, SessionLimits,
    VerifiedFrame,
    tests::{
        fixtures::{decode_error, name, non_zero, request, round_trip_reply},
        samples::{command_outcome, impact_report, transaction},
    },
};

const MIB: u64 = 1 << 20;

fn node(kind: ModelKind, raw: &str) -> NodeRef {
    NodeRef::new(kind, name::<ModelName>(raw))
}

fn by_tenant() -> ParametrizerName {
    name("by_tenant")
}

fn for_each_branch() -> HeldPer {
    HeldPer::Branch {
        parametrizer: by_tenant(),
    }
}

fn holding(kind: PlannedHoldingKind, per: HeldPer, limit: HoldingLimit) -> PlannedHolding {
    PlannedHolding { kind, per, limit }
}

fn unlimited(because: UnlimitedHolding) -> HoldingLimit {
    HoldingLimit::Unlimited {
        known_bytes: MIB,
        because,
    }
}

fn branch_copies() -> RunningCopies {
    RunningCopies {
        parametrizers: BTreeSet::from([by_tenant()]),
        outside_branches: false,
    }
}

fn branches(count: u64) -> BTreeMap<ParametrizerName, u64> {
    BTreeMap::from([(by_tenant(), count)])
}

fn on(server: &str, units: NonZeroU64, added: u64) -> BTreeMap<ClusterNodeName, UnitsOnServer> {
    BTreeMap::from([(name(server), UnitsOnServer { units, added })])
}

fn assessed(parts: NodeMemoryPlanParts) -> AssessedNode {
    AssessedNode {
        plan: NodeMemoryPlan::new(parts).assured("the example names only branches it serves"),
        elsewhere: BTreeMap::new(),
    }
}

/// A deduplicator over two partitions, whose request does not fit `node-1`.
fn partitioned() -> AssessedNode {
    let mut assessed = assessed(NodeMemoryPlanParts {
        node: node(ModelKind::Deduplicator, "first_seen"),
        request: Some(MemoryRequest::new(non_zero(2 * MIB))),
        copies: branch_copies(),
        holdings: vec![
            holding(
                PlannedHoldingKind::CollectedInput {
                    relay: name("notifications"),
                },
                for_each_branch(),
                unlimited(UnlimitedHolding::CollectWithoutMaxBatchSize),
            ),
            holding(
                PlannedHoldingKind::RememberedKeys,
                for_each_branch(),
                unlimited(UnlimitedHolding::NoLimitToDeclare),
            ),
            holding(
                PlannedHoldingKind::RouteOutput {
                    relay: name("first_notifications"),
                    buffers: non_zero(1),
                },
                for_each_branch(),
                HoldingLimit::Bytes(MIB),
            ),
        ],
        units: PlannedUnits::Scheduled {
            runs: vec![
                PlannedUnitRun {
                    range: PlannedUnitRange::Partitions { first: 0, last: 0 },
                    branches: branches(1001),
                    partitions: BTreeMap::new(),
                    servers: on("node-1", non_zero(1), 1),
                },
                PlannedUnitRun {
                    range: PlannedUnitRange::Partitions {
                        first: 1,
                        last: u32::MAX,
                    },
                    branches: branches(1000),
                    partitions: BTreeMap::new(),
                    servers: BTreeMap::new(),
                },
            ],
        },
    });
    assessed.elsewhere.insert(name("node-1"), name("node-2"));
    assessed
}

/// A graph node that runs once on `node-2` and holds everything a node can hold.
fn unparametrized() -> AssessedNode {
    let kinds = [
        PlannedHoldingKind::ErrorOutput {
            relay: name("failed"),
            buffers: NonZeroU64::MAX,
        },
        PlannedHoldingKind::WaitingInput,
        PlannedHoldingKind::Emission,
        PlannedHoldingKind::EmittedRows,
        PlannedHoldingKind::MaterializedRow,
        PlannedHoldingKind::OrderingKeys,
        PlannedHoldingKind::WaitingRecords,
        PlannedHoldingKind::CarriedState,
        PlannedHoldingKind::GuestMemory,
        PlannedHoldingKind::GuestTables { elements: u64::MAX },
        PlannedHoldingKind::GuestSaves {
            saves: NonZeroU64::MAX,
        },
        PlannedHoldingKind::UndecidedInput,
        PlannedHoldingKind::PausedInput,
        PlannedHoldingKind::HashMapRows,
    ];
    let mut holdings = vec![
        holding(
            PlannedHoldingKind::RelayBatches {
                capacity: NonZeroU64::MAX,
            },
            HeldPer::Unit,
            unlimited(UnlimitedHolding::WrittenWithoutLimit {
                writer: node(ModelKind::Ingestor, "incoming"),
            }),
        ),
        holding(
            PlannedHoldingKind::RouteOutput {
                relay: name("incoming"),
                buffers: NonZeroU64::MAX,
            },
            HeldPer::Unit,
            unlimited(UnlimitedHolding::FlushImmediate),
        ),
        holding(
            PlannedHoldingKind::WindowState,
            HeldPer::Unit,
            unlimited(UnlimitedHolding::WithoutMaxStateSize),
        ),
    ];
    for kind in kinds {
        holdings.push(holding(kind, HeldPer::Unit, HoldingLimit::Bytes(u64::MAX)));
    }
    assessed(NodeMemoryPlanParts {
        node: node(ModelKind::WasmProcessor, "guest"),
        request: None,
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings,
        units: PlannedUnits::Scheduled {
            runs: vec![PlannedUnitRun {
                range: PlannedUnitRange::Single,
                branches: BTreeMap::new(),
                partitions: BTreeMap::new(),
                servers: on("node-2", non_zero(1), 1),
            }],
        },
    })
}

/// An emitter with as many instances as a plan can count, each of which gathers the input of as many
/// partitions.
fn instanced() -> AssessedNode {
    assessed(NodeMemoryPlanParts {
        node: node(ModelKind::Emitter, "archive"),
        request: None,
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings: vec![holding(
            PlannedHoldingKind::CollectedInput {
                relay: name("incoming"),
            },
            HeldPer::Partition {
                parametrizer: by_tenant(),
            },
            HoldingLimit::Bytes(MIB),
        )],
        units: PlannedUnits::Scheduled {
            runs: vec![PlannedUnitRun {
                range: PlannedUnitRange::Instances {
                    first: 0,
                    last: u64::MAX - 1,
                },
                branches: BTreeMap::new(),
                partitions: BTreeMap::from([(by_tenant(), u64::MAX)]),
                servers: on("node-3", NonZeroU64::MAX, u64::MAX),
            }],
        },
    })
}

/// A graph node that still waits for its partitions.
fn awaiting(raw: &str, units: Option<NonZeroU64>) -> AssessedNode {
    assessed(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, raw),
        request: Some(MemoryRequest::new(non_zero(2 * MIB))),
        copies: branch_copies(),
        holdings: Vec::new(),
        units: PlannedUnits::AwaitingPartitions {
            units,
            branches: branches(3000),
        },
    })
}

fn group(hierarchy: ControlGroupHierarchy) -> ControlGroup {
    ControlGroup {
        hierarchy,
        path: "/orders/server".to_string(),
    }
}

fn missing(figure: MemoryFigure, reason: UnmeasuredReason) -> MissingMemoryFigure {
    MissingMemoryFigure { figure, reason }
}

/// An assessment that holds every variant of a plan and of a server's room.
pub(crate) fn assessment_example() -> MemoryAssessment {
    let unified = || group(ControlGroupHierarchy::Unified);
    let memory_controller = || group(ControlGroupHierarchy::MemoryController);
    let servers = BTreeMap::from([
        (
            name("node-1"),
            PlannedServerRoom::Read(MemoryRoom {
                bytes: 1 << 30,
                bound: MemoryRoomBound::Data,
                missing: Vec::new(),
            }),
        ),
        (
            name("node-2"),
            PlannedServerRoom::Read(MemoryRoom {
                bytes: u64::MAX - 1,
                bound: MemoryRoomBound::ControlGroup(unified()),
                missing: vec![
                    missing(MemoryFigure::AvailableRam, UnmeasuredReason::NotReported),
                    missing(MemoryFigure::ControlGroups, UnmeasuredReason::Unreadable),
                    missing(
                        MemoryFigure::ControlGroupLimit(memory_controller()),
                        UnmeasuredReason::NotUnderstood,
                    ),
                    missing(
                        MemoryFigure::ControlGroupUsage(memory_controller()),
                        UnmeasuredReason::NotTaken,
                    ),
                    missing(
                        MemoryFigure::ControlGroupFileCache(unified()),
                        UnmeasuredReason::NotReported,
                    ),
                ],
            }),
        ),
        (
            name("node-3"),
            PlannedServerRoom::NotRead {
                reason: "the node is not live".to_string(),
            },
        ),
        (
            name("node-4"),
            PlannedServerRoom::Read(MemoryRoom {
                bytes: 0,
                bound: MemoryRoomBound::AvailableRam,
                missing: Vec::new(),
            }),
        ),
    ]);
    MemoryAssessment {
        nodes: vec![
            partitioned(),
            instanced(),
            awaiting("orders", None),
            awaiting("payments", Some(non_zero(3))),
            unparametrized(),
        ],
        servers,
        crowded: vec![CrowdedParametrizer {
            parametrizer: by_tenant(),
            partitions: NonZeroU16::MAX,
            max_branches: non_zero(3000),
        }],
    }
}

/// What a command that made the change of [`assessment_example`] warns about: two servers without
/// the room, one of them short of a figure that is not known in full, two nodes whose partitions
/// are not known and a crowded parametrizer.
pub(crate) fn warnings_example() -> MemoryWarnings {
    assessment_example().warnings()
}

fn round_trip_assessment(assessment: &MemoryAssessment) -> MemoryAssessment {
    let limits = SessionLimits::DEFAULT;
    let mut encoder = Encoder::new(limits.frame_bytes(), &limits);
    let table = encode_assessment(&mut encoder, assessment)
        .assured("the assessment fits the default limits");
    encoder.fbb().finish(table, None);
    let table = flatbuffers::root::<wire::MemoryAssessment<'_>>(encoder.fbb().finished_data())
        .assured("an encoded assessment verifies");
    decode_assessment(Decoder::new(&limits), table).assured("an encoded assessment decodes")
}

fn round_trip_warnings(warnings: MemoryWarnings) {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.memory_warnings = Some(Box::new(warnings));
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    assert_eq!(round_trip_reply(&reply), reply);
}

#[test]
fn an_assessment_keeps_every_holding_limit_unit_and_room() {
    let assessment = assessment_example();
    assert_eq!(round_trip_assessment(&assessment), assessment);
    let nothing = MemoryAssessment::default();
    assert_eq!(round_trip_assessment(&nothing), nothing);
}

#[test]
fn warnings_keep_every_shortfall_pending_node_and_crowded_parametrizer() {
    let warnings = warnings_example();
    assert_eq!(warnings.shortfalls.len(), 2);
    assert_eq!(
        warnings.shortfalls[0].nodes[0].elsewhere,
        Some(name("node-2"))
    );
    assert_eq!(warnings.awaiting.len(), 2);
    assert_eq!(warnings.crowded.len(), 1);
    round_trip_warnings(warnings);
    round_trip_warnings(MemoryWarnings::default());
}

/// How many units of a run one server runs, exactly as its table carries it.
#[derive(Debug, Clone, Copy)]
struct RawServer<'a> {
    server: &'a str,
    units: u64,
    added: u64,
}

/// The plan of one graph node with one unit, exactly as its tables carry it, so that it can hold
/// what a typed plan cannot.
#[derive(Debug, Clone, Copy)]
struct RawPlan<'a> {
    request: Option<u64>,
    copies: &'a [&'a str],
    holding: wire::PlannedHoldingKind,
    /// How many pieces a holding consists of that counts them.
    pieces: u64,
    single: Option<wire::SingleHoldingKind>,
    /// How often a unit holds it, by the branches or the partitions of `by_tenant`.
    per: wire::HeldPer,
    limit: wire::HoldingLimit,
    because: wire::UnlimitedReason,
    missing: Option<wire::MissingLimitReason>,
    range: wire::PlannedUnitRange,
    branches: &'a [&'a str],
    partitions: &'a [&'a str],
    servers: &'a [RawServer<'a>],
}

/// A plan the decoder takes, for a case to change one thing of.
const VALID: RawPlan<'static> = RawPlan {
    request: Some(1),
    copies: &["by_region", "by_tenant"],
    holding: wire::PlannedHoldingKind::RelayBatchesHolding,
    pieces: 1,
    single: Some(wire::SingleHoldingKind::Emission),
    per: wire::HeldPer::HeldPerPartition,
    limit: wire::HoldingLimit::NoDeclaredLimit,
    because: wire::UnlimitedReason::MissingLimit,
    missing: Some(wire::MissingLimitReason::NoLimitToDeclare),
    range: wire::PlannedUnitRange::SingleUnit,
    branches: &["by_region", "by_tenant"],
    partitions: &["by_region", "by_tenant"],
    servers: &[
        RawServer {
            server: "node-1",
            units: 1,
            added: 1,
        },
        RawServer {
            server: "node-2",
            units: 1,
            added: 0,
        },
    ],
};

impl RawPlan<'_> {
    fn holding(self, builder: &mut FlatBufferBuilder<'_>) -> WIPOffset<UnionWIPOffset> {
        let relay = builder.create_string("failed");
        match self.holding {
            wire::PlannedHoldingKind::SingleHolding => {
                wire::SingleHolding::create(builder, &wire::SingleHoldingArgs { kind: self.single })
                    .as_union_value()
            }
            wire::PlannedHoldingKind::RouteOutputHolding => wire::RouteOutputHolding::create(
                builder,
                &wire::RouteOutputHoldingArgs {
                    relay: Some(relay),
                    buffers: self.pieces,
                },
            )
            .as_union_value(),
            wire::PlannedHoldingKind::ErrorOutputHolding => wire::ErrorOutputHolding::create(
                builder,
                &wire::ErrorOutputHoldingArgs {
                    relay: Some(relay),
                    buffers: self.pieces,
                },
            )
            .as_union_value(),
            wire::PlannedHoldingKind::GuestSavesHolding => wire::GuestSavesHolding::create(
                builder,
                &wire::GuestSavesHoldingArgs { saves: self.pieces },
            )
            .as_union_value(),
            // An undeclared kind carries the table of a declared one.
            _ => wire::RelayBatchesHolding::create(
                builder,
                &wire::RelayBatchesHoldingArgs {
                    capacity: self.pieces,
                },
            )
            .as_union_value(),
        }
    }

    fn per(self, builder: &mut FlatBufferBuilder<'_>) -> WIPOffset<UnionWIPOffset> {
        let parametrizer = Some(builder.create_string("by_tenant"));
        match self.per {
            wire::HeldPer::HeldPerUnit => {
                wire::HeldPerUnit::create(builder, &wire::HeldPerUnitArgs {}).as_union_value()
            }
            wire::HeldPer::HeldPerBranch => {
                wire::HeldPerBranch::create(builder, &wire::HeldPerBranchArgs { parametrizer })
                    .as_union_value()
            }
            // An undeclared frequency carries the table of a declared one.
            _ => wire::HeldPerPartition::create(
                builder,
                &wire::HeldPerPartitionArgs { parametrizer },
            )
            .as_union_value(),
        }
    }

    fn limit(self, builder: &mut FlatBufferBuilder<'_>) -> WIPOffset<UnionWIPOffset> {
        let because = wire::MissingLimit::create(
            builder,
            &wire::MissingLimitArgs {
                reason: self.missing,
            },
        );
        wire::NoDeclaredLimit::create(
            builder,
            &wire::NoDeclaredLimitArgs {
                known_bytes: 1,
                because_type: self.because,
                because: Some(because.as_union_value()),
            },
        )
        .as_union_value()
    }

    fn units(self, builder: &mut FlatBufferBuilder<'_>) -> WIPOffset<UnionWIPOffset> {
        let mut branches = Vec::new();
        for parametrizer in self.branches {
            let parametrizer = builder.create_string(parametrizer);
            branches.push(wire::ServedBranches::create(
                builder,
                &wire::ServedBranchesArgs {
                    parametrizer: Some(parametrizer),
                    branches: 1,
                },
            ));
        }
        let branches = builder.create_vector(&branches);
        let mut partitions = Vec::new();
        for parametrizer in self.partitions {
            let parametrizer = builder.create_string(parametrizer);
            partitions.push(wire::ReadPartitions::create(
                builder,
                &wire::ReadPartitionsArgs {
                    parametrizer: Some(parametrizer),
                    partitions: 1,
                },
            ));
        }
        let partitions = builder.create_vector(&partitions);
        let mut servers = Vec::new();
        for RawServer {
            server,
            units,
            added,
        } in self.servers
        {
            let server = builder.create_string(server);
            servers.push(wire::UnitsOnServer::create(
                builder,
                &wire::UnitsOnServerArgs {
                    server: Some(server),
                    units: *units,
                    added: *added,
                },
            ));
        }
        let servers = builder.create_vector(&servers);
        let range = wire::SingleUnit::create(builder, &wire::SingleUnitArgs {});
        let run = wire::PlannedUnitRun::create(
            builder,
            &wire::PlannedUnitRunArgs {
                range_type: self.range,
                range: Some(range.as_union_value()),
                branches: Some(branches),
                partitions: Some(partitions),
                servers: Some(servers),
            },
        );
        let runs = builder.create_vector(&[run]);
        wire::ScheduledUnits::create(builder, &wire::ScheduledUnitsArgs { runs: Some(runs) })
            .as_union_value()
    }

    /// What the decoder makes of the plan.
    fn decode(self) -> Result<NodeMemoryPlan, Report<WireDecodeError>> {
        let mut builder = FlatBufferBuilder::new();
        let raw_name = builder.create_string("first_seen");
        let node = wire::NodeRef::create(
            &mut builder,
            &wire::NodeRefArgs {
                kind: Some(wire::ModelKind::Deduplicator),
                name: Some(raw_name),
            },
        );
        let mut copies = Vec::new();
        for parametrizer in self.copies {
            copies.push(builder.create_string(parametrizer));
        }
        let copies = builder.create_vector(&copies);
        let kind = self.holding(&mut builder);
        let per = self.per(&mut builder);
        let limit = self.limit(&mut builder);
        let holding = wire::PlannedHolding::create(
            &mut builder,
            &wire::PlannedHoldingArgs {
                kind_type: self.holding,
                kind: Some(kind),
                per_type: self.per,
                per: Some(per),
                limit_type: self.limit,
                limit: Some(limit),
            },
        );
        let holdings = builder.create_vector(&[holding]);
        let units = self.units(&mut builder);
        let plan = wire::NodeMemoryPlan::create(
            &mut builder,
            &wire::NodeMemoryPlanArgs {
                node: Some(node),
                request: self.request,
                copies_for_branches_of: Some(copies),
                copy_outside_branches: false,
                holdings: Some(holdings),
                units_type: wire::PlannedUnits::ScheduledUnits,
                units: Some(units),
            },
        );
        builder.finish(plan, None);
        let table = flatbuffers::root::<wire::NodeMemoryPlan<'_>>(builder.finished_data())
            .assured("the hand-built plan is structurally valid");
        decode_plan(Decoder::new(&SessionLimits::DEFAULT), table)
    }
}

#[test]
fn a_plan_that_no_graph_node_can_have_is_refused() {
    for per in [
        wire::HeldPer::HeldPerUnit,
        wire::HeldPer::HeldPerBranch,
        wire::HeldPer::HeldPerPartition,
    ] {
        assert!(RawPlan { per, ..VALID }.decode().is_ok(), "{per:?}");
    }
    let server = |server, units, added| RawServer {
        server,
        units,
        added,
    };
    let zero = |field| WireDecodeError::ZeroValue { field };
    let unordered = |field| WireDecodeError::NonCanonicalSet { field };
    let unknown = |field| WireDecodeError::UnknownEnumValue { field, value: 255 };
    let variant = |field| WireDecodeError::UnknownUnionVariant {
        field,
        discriminant: 255,
    };
    let contradiction = WireDecodeError::InvalidValue {
        field: "NodeMemoryPlan",
        kind: "memory plan",
    };
    let cases = [
        (
            RawPlan {
                request: Some(0),
                ..VALID
            },
            zero("NodeMemoryPlan.request"),
        ),
        (
            RawPlan { pieces: 0, ..VALID },
            zero("RelayBatchesHolding.capacity"),
        ),
        (
            RawPlan {
                holding: wire::PlannedHoldingKind::RouteOutputHolding,
                pieces: 0,
                ..VALID
            },
            zero("RouteOutputHolding.buffers"),
        ),
        (
            RawPlan {
                holding: wire::PlannedHoldingKind::ErrorOutputHolding,
                pieces: 0,
                ..VALID
            },
            zero("ErrorOutputHolding.buffers"),
        ),
        (
            RawPlan {
                holding: wire::PlannedHoldingKind::GuestSavesHolding,
                pieces: 0,
                ..VALID
            },
            zero("GuestSavesHolding.saves"),
        ),
        (
            RawPlan {
                servers: &[server("node-1", 0, 0)],
                ..VALID
            },
            zero("UnitsOnServer.units"),
        ),
        (
            RawPlan {
                copies: &["by_tenant", "by_region"],
                ..VALID
            },
            unordered("NodeMemoryPlan.copies_for_branches_of"),
        ),
        (
            RawPlan {
                branches: &["by_tenant", "by_region"],
                ..VALID
            },
            unordered("PlannedUnitRun.branches"),
        ),
        (
            RawPlan {
                partitions: &["by_tenant", "by_region"],
                ..VALID
            },
            unordered("PlannedUnitRun.partitions"),
        ),
        (
            RawPlan {
                servers: &[server("node-1", 1, 1), server("node-1", 1, 0)],
                ..VALID
            },
            unordered("PlannedUnitRun.servers"),
        ),
        (
            RawPlan {
                holding: wire::PlannedHoldingKind::SingleHolding,
                single: Some(wire::SingleHoldingKind(255)),
                ..VALID
            },
            unknown("SingleHolding.kind"),
        ),
        (
            RawPlan {
                missing: Some(wire::MissingLimitReason(255)),
                ..VALID
            },
            unknown("MissingLimit.reason"),
        ),
        (
            RawPlan {
                holding: wire::PlannedHoldingKind::SingleHolding,
                single: None,
                ..VALID
            },
            WireDecodeError::MissingField {
                field: "SingleHolding.kind",
            },
        ),
        (
            RawPlan {
                missing: None,
                ..VALID
            },
            WireDecodeError::MissingField {
                field: "MissingLimit.reason",
            },
        ),
        (
            RawPlan {
                holding: wire::PlannedHoldingKind(255),
                ..VALID
            },
            variant("PlannedHolding.kind"),
        ),
        (
            RawPlan {
                per: wire::HeldPer(255),
                ..VALID
            },
            variant("PlannedHolding.per"),
        ),
        (
            RawPlan {
                limit: wire::HoldingLimit(255),
                ..VALID
            },
            variant("PlannedHolding.limit"),
        ),
        (
            RawPlan {
                because: wire::UnlimitedReason(255),
                ..VALID
            },
            variant("NoDeclaredLimit.because"),
        ),
        (
            RawPlan {
                range: wire::PlannedUnitRange(255),
                ..VALID
            },
            variant("PlannedUnitRun.range"),
        ),
        // A copy for each branch of a parametrizer whose branches no unit names.
        (
            RawPlan {
                branches: &["by_region"],
                ..VALID
            },
            contradiction.clone(),
        ),
        // A holding for each partition of a parametrizer whose partitions no unit names.
        (
            RawPlan {
                partitions: &["by_region"],
                ..VALID
            },
            contradiction.clone(),
        ),
        // More units added to a server than run there.
        (
            RawPlan {
                servers: &[server("node-1", 1, 2)],
                ..VALID
            },
            contradiction,
        ),
    ];
    for (raw, refusal) in cases {
        assert_eq!(decode_error(raw.decode()), refusal, "{raw:?}");
    }
}

#[test]
fn a_crowded_parametrizer_without_partitions_or_branches_is_refused() {
    let decode = |partitions, max_branches| {
        let mut builder = FlatBufferBuilder::new();
        let parametrizer = builder.create_string("by_tenant");
        let crowded = wire::CrowdedParametrizer::create(
            &mut builder,
            &wire::CrowdedParametrizerArgs {
                parametrizer: Some(parametrizer),
                partitions,
                max_branches,
            },
        );
        builder.finish(crowded, None);
        let table = flatbuffers::root::<wire::CrowdedParametrizer<'_>>(builder.finished_data())
            .assured("the hand-built table is structurally valid");
        decode_crowded(Decoder::new(&SessionLimits::DEFAULT), table)
    };
    assert!(decode(4, 3).is_ok());
    let zero = |field| WireDecodeError::ZeroValue { field };
    assert_eq!(
        decode_error(decode(0, 3)),
        zero("CrowdedParametrizer.partitions")
    );
    assert_eq!(
        decode_error(decode(4, 0)),
        zero("CrowdedParametrizer.max_branches")
    );
}

/// A reply frame with the plan of a transaction and every warning, damaged at any of its bytes, and
/// arbitrary bytes are refused with a typed error or decode. A plan and warnings that decode are
/// ones the encoder writes: they read back as themselves.
#[test]
fn bolero_damaged_memory_plan_frames_are_refused_or_keep_a_canonical_plan() {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.memory_warnings = Some(Box::new(warnings_example()));
    outcome.inspection = Some(Box::new(TransactionInspection {
        transaction: transaction(TransactionLifecycle::Committed),
        operation: None,
        report: impact_report(),
    }));
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    let limits = SessionLimits::DEFAULT;
    let ReplyDelivery::Frame(frame) = reply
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
            if let Some(warnings) = outcome.memory_warnings {
                round_trip_warnings(*warnings);
            }
            if let Some(inspection) = outcome.inspection
                && let Some(assessment) = inspection.report.memory()
            {
                assert_eq!(round_trip_assessment(assessment), *assessment);
            }
        });
}

#[test]
fn bolero_memory_plans_and_warnings_keep_every_part() {
    bolero::check!()
        .with_type::<[u8; 1024]>()
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(&input[1..], Domain::Vocabulary);
            if input[0] & 1 == 0 {
                let assessment = arbitrary.memory_assessment();
                assert_eq!(round_trip_assessment(&assessment), assessment);
            } else {
                round_trip_warnings(arbitrary.memory_warnings());
            }
        });
}
