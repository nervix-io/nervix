//! Tests of the lines an operator reads about the memory of a graph.

use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AssessedNode, BufferMeasurement, BufferMemory, ClusterNodeIncarnation, ClusterNodeName,
    CrowdedParametrizer, DomainHoldings, GraphNodeHoldings, HeldMemoryReport, HeldPer,
    HoldingLimit, LiveBranchCount, LiveBranches, Measured, MeasuredMemory, MemoryFigure,
    MemoryRequest, MemoryRoom, MemoryRoomBound, MissingMemoryFigure, ModelKind, ModelName,
    NodeHoldings, NodeMemoryPlan, NodeMemoryPlanParts, NodeMemoryReading, NodeRef,
    ParametrizerName, PhysicalHoldings, PhysicalMemoryId, PlannedHolding, PlannedHoldingKind,
    PlannedServerRoom, PlannedUnitRange, PlannedUnitRun, PlannedUnits, RelayName, RunningCopies,
    ServerDomainMemory, Timestamp, Uncounted, UncountedPartitions, UnitsOnServer, UnlimitedHolding,
    UnmeasuredReason,
};
use nonzero_ext::nonzero;

use super::*;

const MIB: u64 = 1_048_576;

fn parametrizer() -> ParametrizerName {
    ParametrizerName::parse("by_tenant").assured("the test parametrizer is an accepted literal")
}

fn server(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test servers are accepted literals")
}

fn relay(name: &str) -> RelayName {
    RelayName::parse(name).assured("the test relays are accepted literals")
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    let name = ModelName::parse(name).assured("the test nodes are accepted literals");
    NodeRef::new(kind, name)
}

fn mebibytes(count: u64) -> u64 {
    count
        .checked_mul(MIB)
        .assured("the test sizes are a few gibibytes")
}

fn per_branch() -> HeldPer {
    HeldPer::Branch {
        parametrizer: parametrizer(),
    }
}

/// A route to `to` that sends at one mebibyte.
fn output(to: &str, per: HeldPer) -> PlannedHolding {
    PlannedHolding {
        kind: PlannedHoldingKind::RouteOutput {
            relay: relay(to),
            buffers: nonzero!(1u64),
        },
        per,
        limit: HoldingLimit::Bytes(MIB),
    }
}

fn unlimited(kind: PlannedHoldingKind, per: HeldPer, because: UnlimitedHolding) -> PlannedHolding {
    PlannedHolding {
        kind,
        per,
        limit: HoldingLimit::Unlimited {
            known_bytes: 0,
            because,
        },
    }
}

/// `units` of a node on each of these servers, all of them added.
fn on(servers: &[(&str, NonZeroU64)]) -> BTreeMap<ClusterNodeName, UnitsOnServer> {
    let mut placed = BTreeMap::new();
    for (name, units) in servers {
        let units = UnitsOnServer {
            units: *units,
            added: units.get(),
        };
        placed.insert(server(name), units);
    }
    placed
}

fn run(
    range: PlannedUnitRange,
    branches: Option<u64>,
    servers: &[(&str, NonZeroU64)],
) -> PlannedUnitRun {
    let mut of_parametrizer = BTreeMap::new();
    if let Some(count) = branches {
        of_parametrizer.insert(parametrizer(), count);
    }
    PlannedUnitRun {
        range,
        branches: of_parametrizer,
        partitions: BTreeMap::new(),
        servers: on(servers),
    }
}

fn once_for_each_branch() -> RunningCopies {
    RunningCopies {
        parametrizers: BTreeSet::from([parametrizer()]),
        outside_branches: false,
    }
}

fn once() -> RunningCopies {
    RunningCopies {
        parametrizers: BTreeSet::new(),
        outside_branches: true,
    }
}

fn plan(parts: NodeMemoryPlanParts) -> NodeMemoryPlan {
    NodeMemoryPlan::new(parts).assured("the test plans count the branches they name")
}

/// Two partitions of 1,000 branches each on `node-1`, which send at 1 MiB and remember keys that
/// nothing limits.
fn first_seen(request: Option<MemoryRequest>) -> NodeMemoryPlan {
    plan(NodeMemoryPlanParts {
        node: node(ModelKind::Deduplicator, "first_seen"),
        request,
        copies: once_for_each_branch(),
        holdings: vec![
            unlimited(
                PlannedHoldingKind::RememberedKeys,
                per_branch(),
                UnlimitedHolding::NoLimitToDeclare,
            ),
            output("first_notifications", per_branch()),
        ],
        units: PlannedUnits::Scheduled {
            runs: vec![run(
                PlannedUnitRange::Partitions { first: 0, last: 1 },
                Some(1_000),
                &[("node-1", nonzero!(2u64))],
            )],
        },
    })
}

/// One unit on `node-1` that keeps a batch of 1 MiB for its consumers.
fn first_notifications() -> NodeMemoryPlan {
    plan(NodeMemoryPlanParts {
        node: node(ModelKind::Relay, "first_notifications"),
        request: None,
        copies: once_for_each_branch(),
        holdings: vec![PlannedHolding {
            kind: PlannedHoldingKind::RelayBatches {
                capacity: nonzero!(1u64),
            },
            per: HeldPer::Unit,
            limit: HoldingLimit::Bytes(MIB),
        }],
        units: PlannedUnits::Scheduled {
            runs: vec![run(
                PlannedUnitRange::Single,
                Some(2_000),
                &[("node-1", nonzero!(1u64))],
            )],
        },
    })
}

/// An input that reads a topic whose partitions no broker has reported.
fn orders() -> NodeMemoryPlan {
    plan(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, "orders"),
        request: Some(MemoryRequest::new(nonzero!(2_097_152u64))),
        copies: once_for_each_branch(),
        holdings: vec![output("incoming", per_branch())],
        units: PlannedUnits::AwaitingPartitions {
            units: None,
            branches: BTreeMap::from([(parametrizer(), 3_000)]),
        },
    })
}

fn room(bytes: u64, bound: MemoryRoomBound, missing: Vec<MissingMemoryFigure>) -> MemoryRoom {
    MemoryRoom {
        bytes,
        bound,
        missing,
    }
}

fn stays(plan: NodeMemoryPlan) -> AssessedNode {
    AssessedNode {
        plan,
        elsewhere: BTreeMap::new(),
    }
}

/// What `nodes` come to on a server with 1 GiB of room.
fn assessed(nodes: Vec<AssessedNode>) -> MemoryAssessment {
    let room = room(mebibytes(1_024), MemoryRoomBound::Data, Vec::new());
    MemoryAssessment {
        nodes,
        servers: BTreeMap::from([(server("node-1"), PlannedServerRoom::Read(room))]),
        crowded: Vec::new(),
    }
}

fn crowded() -> CrowdedParametrizer {
    CrowdedParametrizer {
        parametrizer: parametrizer(),
        partitions: nonzero!(5u16),
        max_branches: nonzero!(3u64),
    }
}

/// Every line of the warnings `assessment` raises.
fn warning_lines(assessment: &MemoryAssessment, domain: Option<&DomainName>) -> Vec<String> {
    let text = MemoryWarningText {
        warnings: &assessment.warnings(),
        domain,
    };
    text.messages()
        .iter()
        .flat_map(|message| message.lines())
        .map(str::to_string)
        .collect()
}

#[test]
fn a_shortfall_lists_each_node_with_its_figure_and_a_server_that_has_the_room() {
    let relay = AssessedNode {
        plan: first_notifications(),
        elsewhere: BTreeMap::from([(server("node-1"), server("node-2"))]),
    };
    assert_eq!(
        warning_lines(&assessed(vec![stays(first_seen(None)), relay]), None),
        [
            "warning: the memory planned for this change does not fit",
            "  server node-1: planned at least 2001MiB, room 1GiB limited by data, short by at \
             least 977MiB",
            "    deduplicator first_seen, 2 units: at least 2000MiB, the most they can hold",
            "    relay first_notifications: 1MiB, the most it can hold; node-2 has room for it",
        ]
    );
}

#[test]
fn a_shortfall_says_which_figures_an_operator_wrote_and_leaves_out_nodes_without_any() {
    let request = MemoryRequest::new(nonzero!(2_097_152u64));
    let emitter = plan(NodeMemoryPlanParts {
        node: node(ModelKind::Emitter, "publish"),
        request: None,
        copies: once(),
        holdings: vec![unlimited(
            PlannedHoldingKind::Emission,
            HeldPer::Unit,
            UnlimitedHolding::FlushImmediate,
        )],
        units: PlannedUnits::Scheduled {
            runs: vec![run(
                PlannedUnitRange::Single,
                None,
                &[("node-1", nonzero!(1u64))],
            )],
        },
    });
    assert_eq!(
        warning_lines(
            &assessed(vec![stays(first_seen(Some(request))), stays(emitter)]),
            None
        ),
        [
            "warning: the memory planned for this change does not fit",
            "  server node-1: planned at least 4000MiB, room 1GiB limited by data, short by at \
             least 2976MiB",
            "    deduplicator first_seen, 2 units: 4000MiB, by its MEMORY REQUEST",
        ]
    );
}

#[test]
fn unknown_and_crowded_partitions_are_warnings_of_their_own() {
    let assessment = MemoryAssessment {
        crowded: vec![crowded()],
        ..assessed(vec![stays(orders())])
    };
    assert_eq!(
        warning_lines(&assessment, None),
        [
            "warning: an input has not reported its partitions yet, so what each partition is \
             planned to hold is pending",
            "  ingestor orders: 6000MiB in all, by its MEMORY REQUEST",
            "warning: parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition \
             holds at least one branch, so it can hold 5",
        ]
    );
}

#[test]
fn a_pending_node_that_nothing_limits_shows_no_figure() {
    let immediate = plan(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, "orders"),
        request: None,
        copies: once_for_each_branch(),
        holdings: vec![unlimited(
            PlannedHoldingKind::RouteOutput {
                relay: relay("incoming"),
                buffers: nonzero!(1u64),
            },
            per_branch(),
            UnlimitedHolding::FlushImmediate,
        )],
        units: PlannedUnits::AwaitingPartitions {
            units: None,
            branches: BTreeMap::from([(parametrizer(), 3_000)]),
        },
    });
    assert_eq!(
        warning_lines(&assessed(vec![stays(immediate)]), None),
        [
            "warning: an input has not reported its partitions yet, so what each partition is \
             planned to hold is pending",
            "  ingestor orders: nothing limits what it can hold",
        ]
    );
}

#[test]
fn every_warning_names_the_domain_when_the_command_changes_several() {
    let domain = DomainName::parse("shop").assured("the test domain is an accepted literal");
    let assessment = MemoryAssessment {
        crowded: vec![crowded()],
        ..assessed(vec![stays(orders()), stays(first_seen(None))])
    };
    let headings = warning_lines(&assessment, Some(&domain))
        .into_iter()
        .filter(|line| line.starts_with("warning: "))
        .collect::<Vec<_>>();
    assert_eq!(
        headings,
        [
            "warning: domain 'shop': the memory planned for this change does not fit",
            "warning: domain 'shop': an input has not reported its partitions yet, so what each \
             partition is planned to hold is pending",
            "warning: domain 'shop': parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; \
             each partition holds at least one branch, so it can hold 5",
        ]
    );
}

#[test]
fn an_assessment_shows_how_each_figure_comes_about_and_what_it_comes_to_on_each_server() {
    let request = MemoryRequest::new(nonzero!(2_097_152u64));
    let incomplete = room(
        mebibytes(2_048),
        MemoryRoomBound::Data,
        vec![MissingMemoryFigure {
            figure: MemoryFigure::AvailableRam,
            reason: UnmeasuredReason::NotReported,
        }],
    );
    let mut assessment = assessed(vec![
        stays(first_seen(Some(request))),
        stays(first_notifications()),
    ]);
    assessment.crowded.push(crowded());
    assessment
        .servers
        .insert(server("node-2"), PlannedServerRoom::Read(incomplete));
    assessment.servers.insert(
        server("node-3"),
        PlannedServerRoom::NotRead {
            reason: "the node is not live".to_string(),
        },
    );
    let text = MemoryAssessmentText {
        assessment: &assessment,
    };
    assert_eq!(
        text.lines(),
        [
            "deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch of \
             by_tenant",
            "  the most it can hold: at least 2000MiB",
            "  for each branch of by_tenant, remembered keys: no size limit",
            "  for each branch of by_tenant, output to first_notifications: 1MiB",
            "  partitions 0-1: 1000 branches of by_tenant each, planned 2000MiB each, on node-1 \
             (2)",
            "relay first_notifications: planned 1MiB, the most it can hold",
            "  once, 1 batch for its consumers: 1MiB",
            "  its one unit: 2000 branches of by_tenant, planned 1MiB, on node-1",
            "parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition holds at \
             least one branch, so it can hold 5",
            "server node-1: planned 4001MiB, room 1GiB limited by data, short by 2977MiB",
            "server node-2: planned 0B, room 2GiB limited by data (incomplete)",
            "server node-3: planned 0B, room not known: the node is not live",
        ]
    );
}

/// A server whose graphs hold 12 MiB of the 1 GiB of Data it has, and `holdings` of it for this
/// one.
fn holding(holdings: DomainHoldings) -> ServerDomainMemory {
    ServerDomainMemory::Reported {
        node: NodeMemoryReading {
            incarnation: ClusterNodeIncarnation::new(1),
            observed_at: Timestamp::from_unix_nanos(1),
            held: HeldMemoryReport {
                total_bytes: mebibytes(12),
                lines: Vec::new(),
            },
            data_limit_bytes: nonzero!(1_073_741_824u64),
            available_ram_bytes: Measured::Value(mebibytes(4_096)),
            control_groups: Measured::Value(Vec::new()),
        },
        holdings,
    }
}

fn gone() -> ServerDomainMemory {
    ServerDomainMemory::Unavailable {
        reason: "the node is not live".to_string(),
        replicas: Default::default(),
    }
}

fn live(count: LiveBranchCount) -> LiveBranches {
    LiveBranches {
        parametrizer: parametrizer(),
        max_branches: nonzero!(2_000u64),
        count,
    }
}

/// The lines of a description from the first one about what is counted and measured now.
fn lines_about_now(
    branches: LiveBranches,
    servers: BTreeMap<ClusterNodeName, ServerDomainMemory>,
) -> Vec<String> {
    let memory = DomainMemory {
        plans: vec![first_notifications()],
        crowded: Vec::new(),
        branches: vec![branches],
        servers,
    };
    DomainMemoryText { memory: &memory }
        .lines()
        .into_iter()
        .skip_while(|line| line != "memory now:")
        .collect()
}

#[test]
fn a_domain_shows_its_plan_apart_from_the_branches_and_the_memory_of_this_moment() {
    let request = MemoryRequest::new(nonzero!(2_097_152u64));
    let relay = GraphNodeHoldings {
        node: node(ModelKind::Relay, "first_notifications"),
        memory: PhysicalMemoryId::HostRam,
        holdings: NodeHoldings {
            shared_bytes: mebibytes(8),
            ..NodeHoldings::NOTHING
        },
    };
    let holdings = DomainHoldings {
        memories: vec![PhysicalHoldings {
            memory: PhysicalMemoryId::HostRam,
            measured: MeasuredMemory::Exactly(mebibytes(8)),
        }],
        nodes: vec![relay],
    };
    let memory = DomainMemory {
        plans: vec![first_seen(Some(request)), first_notifications()],
        crowded: vec![crowded()],
        branches: vec![live(LiveBranchCount::Running {
            counted: 12,
            uncounted: Vec::new(),
        })],
        servers: BTreeMap::from([(server("node-1"), holding(holdings))]),
    };
    assert_eq!(
        DomainMemoryText { memory: &memory }.lines(),
        [
            "memory plan:",
            "  deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch \
             of by_tenant",
            "    the most it can hold: at least 2000MiB",
            "    for each branch of by_tenant, remembered keys: no size limit",
            "    for each branch of by_tenant, output to first_notifications: 1MiB",
            "    partitions 0-1: 1000 branches of by_tenant each, planned 2000MiB each, on node-1 \
             (2)",
            "  relay first_notifications: planned 1MiB, the most it can hold",
            "    once, 1 batch for its consumers: 1MiB",
            "    its one unit: 2000 branches of by_tenant, planned 1MiB, on node-1",
            "  parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition holds \
             at least one branch, so it can hold 5",
            "  server node-1: planned 4001MiB",
            "memory now:",
            "  live branches of by_tenant: 12, MAX BRANCHES 2000",
            "  deduplicator first_seen: holds 0B; planned 4000MiB",
            "  relay first_notifications: holds 8MiB, all of it shared; planned 1MiB",
            "  server node-1: all domains hold 12MiB, room 1012MiB limited by data",
            "    this domain holds 8MiB in RAM",
            "  its servers together hold 8MiB in RAM",
        ]
    );
}

#[test]
fn a_domain_without_a_plan_shows_only_what_a_server_still_holds_for_it() {
    let empty = DomainMemory {
        plans: Vec::new(),
        crowded: Vec::new(),
        branches: Vec::new(),
        servers: BTreeMap::new(),
    };
    assert!(DomainMemoryText { memory: &empty }.lines().is_empty());
    // An ingestor that was dropped while its connector still holds what it had read.
    let ingestor = GraphNodeHoldings {
        node: node(ModelKind::Ingestor, "orders"),
        memory: PhysicalMemoryId::HostRam,
        holdings: NodeHoldings {
            own_bytes: mebibytes(1),
            buffers: vec![BufferMemory {
                connector: "PULSAR".to_string(),
                entity: "TOPIC".to_string(),
                buffer: "receive_queue".to_string(),
                measurement: BufferMeasurement::Unknown,
                bound: "a queue of 1000 messages".to_string(),
                owners: nervix_models::BufferOwners::Independent {
                    kind: nervix_models::BufferOwner::TopicPartitionConsumer,
                    count: None,
                },
                limits: Vec::new(),
            }],
            ..NodeHoldings::NOTHING
        },
    };
    let holdings = DomainHoldings {
        memories: vec![PhysicalHoldings {
            memory: PhysicalMemoryId::HostRam,
            measured: MeasuredMemory::AtLeast(mebibytes(1)),
        }],
        nodes: vec![ingestor],
    };
    let left = DomainMemory {
        servers: BTreeMap::from([(server("node-1"), holding(holdings))]),
        ..empty
    };
    assert_eq!(
        DomainMemoryText { memory: &left }.lines(),
        [
            "memory now:",
            "  ingestor orders: holds at least 1MiB",
            "    PULSAR TOPIC receive_queue: not measured, a queue of 1000 messages, \
             topic-partition consumer count unavailable",
            "  server node-1: all domains hold 12MiB, room 1012MiB limited by data",
            "    this domain holds at least 1MiB in RAM",
            "  its servers together hold at least 1MiB in RAM: 1 buffer not measured",
        ]
    );
}

#[test]
fn a_stopped_domain_has_no_live_branches() {
    assert_eq!(
        lines_about_now(
            live(LiveBranchCount::Stopped),
            BTreeMap::from([(server("node-1"), holding(DomainHoldings::nothing()))])
        ),
        [
            "memory now:",
            "  live branches of by_tenant: none while the domain is stopped, MAX BRANCHES 2000",
            "  relay first_notifications: holds 0B; planned 1MiB",
            "  server node-1: all domains hold 12MiB, room 1012MiB limited by data",
            "    this domain holds 0B in RAM",
            "  its servers together hold 0B in RAM",
        ]
    );
}

#[test]
fn what_nobody_could_count_or_measure_says_why() {
    let not_installed = |name: &str, partitions| UncountedPartitions {
        because: Uncounted::NotInstalled {
            server: server(name),
        },
        partitions,
    };
    let uncounted = vec![
        UncountedPartitions {
            because: Uncounted::WithoutServer,
            partitions: nonzero!(1u64),
        },
        UncountedPartitions {
            because: Uncounted::Unanswered {
                server: server("node-2"),
                reason: "the node is not live".to_string(),
            },
            partitions: nonzero!(2u64),
        },
        not_installed("node-3", nonzero!(1u64)),
        not_installed("node-4", nonzero!(3u64)),
    ];
    assert_eq!(
        lines_about_now(
            live(LiveBranchCount::Running {
                counted: 7,
                uncounted,
            }),
            BTreeMap::from([(server("node-1"), gone()), (server("node-2"), gone())])
        ),
        [
            "memory now:",
            "  live branches of by_tenant: at least 7, MAX BRANCHES 2000",
            "    1 partition without a server",
            "    2 partitions on node-2 not counted: the node is not live",
            "    1 partition on node-3 not counted: node-3 has yet to install it",
            "    3 partitions on node-4 not counted: node-4 has yet to install them",
            "  relay first_notifications: not known; planned 1MiB",
            "  server node-1: not known: the node is not live",
            "  server node-2: not known: the node is not live",
            "  its servers together hold at least 0B in RAM: 2 servers not known",
        ]
    );
}
