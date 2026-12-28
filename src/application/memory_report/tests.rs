//! Tests of the lines an operator reads about the memory of a graph.

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeIncarnation, HeldMemoryReport, Measured, MemoryFigure, MemoryRequest,
    MemoryRoomBound, MissingMemoryFigure, ModelKind, ModelName, NodeMemoryPlanParts,
    NodeMemoryReading, RelayName, RunningCopies, Timestamp, UnmeasuredReason,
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
        kind: PlannedHoldingKind::RouteOutput { relay: relay(to) },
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

#[test]
fn a_plan_without_partitions_shows_its_total_and_what_is_pending() {
    let text = NodeMemoryPlanText { plan: &orders() }.lines();
    assert_eq!(
        text,
        [
            "ingestor orders: planned 6000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant",
            "  the most it can hold: 3000MiB",
            "  for each branch of by_tenant, output to incoming: 1MiB",
            "  its partitions are not known yet: 3000 branches of by_tenant in all, what each one \
             is planned to hold is pending",
        ]
    );
}

/// The first line and the units' lines of an emitter that sends at 1 MiB.
fn emitter_lines(copies: RunningCopies, runs: Vec<PlannedUnitRun>) -> Vec<String> {
    let emitter = plan(NodeMemoryPlanParts {
        node: node(ModelKind::Emitter, "publish"),
        request: Some(MemoryRequest::new(nonzero!(1_048_576u64))),
        copies,
        holdings: Vec::new(),
        units: PlannedUnits::Scheduled { runs },
    });
    let mut lines = NodeMemoryPlanText { plan: &emitter }.lines();
    let maximum = lines.remove(1);
    assert_eq!(maximum, "  the most it can hold: 0B");
    lines
}

#[test]
fn a_request_says_what_it_is_for_and_each_unit_where_it_runs() {
    assert_eq!(
        emitter_lines(
            once(),
            vec![run(
                PlannedUnitRange::Single,
                None,
                &[("node-1", nonzero!(1u64))]
            )]
        ),
        [
            "emitter publish: planned 1MiB, by MEMORY REQUEST 1MiB",
            "  its one unit: planned 1MiB, on node-1",
        ]
    );
    assert_eq!(
        emitter_lines(
            once(),
            vec![run(
                PlannedUnitRange::Instances { first: 0, last: 2 },
                None,
                &[("node-1", nonzero!(1u64)), ("node-2", nonzero!(1u64))]
            )]
        ),
        [
            "emitter publish: planned 3MiB, by MEMORY REQUEST 1MiB for each unit",
            "  instances 0-2: planned 1MiB each, on node-1 (1), node-2 (1), 1 without a server",
        ]
    );
    assert_eq!(
        emitter_lines(
            RunningCopies {
                outside_branches: true,
                ..once_for_each_branch()
            },
            vec![run(PlannedUnitRange::Single, Some(1), &[])]
        ),
        [
            "emitter publish: planned 2MiB, by MEMORY REQUEST 1MiB for each branch of by_tenant, \
             and once outside every branch",
            "  its one unit: 1 branch of by_tenant, planned 2MiB, without a server",
        ]
    );
}

#[test]
fn a_node_that_every_server_runs_names_each_of_them() {
    let endpoint = plan(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, "http_orders"),
        request: None,
        copies: once(),
        holdings: vec![output("incoming", HeldPer::Unit)],
        units: PlannedUnits::Scheduled {
            runs: vec![run(
                PlannedUnitRange::Single,
                None,
                &[("node-1", nonzero!(1u64)), ("node-2", nonzero!(1u64))],
            )],
        },
    });
    assert_eq!(
        NodeMemoryPlanText { plan: &endpoint }.lines(),
        [
            "ingestor http_orders: planned 2MiB, the most it can hold",
            "  for each unit, output to incoming: 1MiB",
            "  its one unit: planned 1MiB, on node-1, node-2",
        ]
    );
}

#[test]
fn every_holding_and_every_missing_limit_has_its_own_words() {
    let of_junction = UnlimitedHolding::WrittenWithoutLimit {
        writer: node(ModelKind::Junction, "forward"),
    };
    let holdings = vec![
        unlimited(
            PlannedHoldingKind::RouteOutput {
                relay: relay("sent"),
            },
            HeldPer::Unit,
            UnlimitedHolding::FlushImmediate,
        ),
        unlimited(
            PlannedHoldingKind::CollectedInput {
                relay: relay("incoming"),
            },
            HeldPer::Unit,
            UnlimitedHolding::CollectWithoutMaxBatchSize,
        ),
        unlimited(
            PlannedHoldingKind::WindowState,
            HeldPer::Unit,
            UnlimitedHolding::WithoutMaxStateSize,
        ),
        unlimited(
            PlannedHoldingKind::RelayBatches {
                capacity: nonzero!(3u64),
            },
            HeldPer::Unit,
            of_junction,
        ),
        PlannedHolding {
            kind: PlannedHoldingKind::PausedInput,
            per: HeldPer::Unit,
            limit: HoldingLimit::Unlimited {
                known_bytes: MIB,
                because: UnlimitedHolding::NoLimitToDeclare,
            },
        },
    ];
    let mixed = plan(NodeMemoryPlanParts {
        node: node(ModelKind::WindowProcessor, "totals"),
        request: None,
        copies: once(),
        holdings,
        units: PlannedUnits::Scheduled {
            runs: vec![run(PlannedUnitRange::Single, None, &[])],
        },
    });
    assert_eq!(
        NodeMemoryPlanText { plan: &mixed }.lines(),
        [
            "window processor totals: planned at least 1MiB, the most it can hold",
            "  once, output to sent: no size limit, because FLUSH IMMEDIATE passes on batches of \
             any size",
            "  once, input collected from incoming: no size limit, because COLLECT FOR has no MAX \
             BATCH SIZE",
            "  once, window state: no size limit, because it has no MAX STATE SIZE",
            "  once, 3 batches for its consumers: no size limit, because junction forward can \
             write batches of any size",
            "  once, input kept while paused: at least 1MiB",
            "  its one unit: planned at least 1MiB, without a server",
        ]
    );
    let mut words = BTreeSet::new();
    for kind in [
        PlannedHoldingKind::Emission,
        PlannedHoldingKind::MaterializedRow,
        PlannedHoldingKind::RememberedKeys,
        PlannedHoldingKind::HeldBackRows,
        PlannedHoldingKind::WaitingRecords,
        PlannedHoldingKind::CarriedState,
        PlannedHoldingKind::GuestMemory,
        PlannedHoldingKind::GuestTables { elements: 64 },
        PlannedHoldingKind::HashMapRows,
    ] {
        words.insert(holding_kind_text(&kind));
    }
    assert_eq!(
        words.iter().map(String::as_str).collect::<Vec<_>>(),
        [
            "carried state",
            "guest memory",
            "guest tables with 64 elements",
            "newest row",
            "records before they are sent",
            "records waiting for a match",
            "remembered keys",
            "rows",
            "rows held back",
        ]
    );
}

/// A server whose graphs hold 12 MiB of the 1 GiB of Data it has.
fn holding() -> InspectedNodeMemory {
    InspectedNodeMemory::Reported(NodeMemoryReading {
        incarnation: ClusterNodeIncarnation::new(1),
        observed_at: Timestamp::from_unix_nanos(1),
        held: HeldMemoryReport {
            total_bytes: mebibytes(12),
            lines: Vec::new(),
        },
        data_limit_bytes: nonzero!(1_073_741_824u64),
        available_ram_bytes: Measured::Value(mebibytes(4_096)),
        control_groups: Measured::Value(Vec::new()),
    })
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
    servers: BTreeMap<ClusterNodeName, InspectedNodeMemory>,
) -> Vec<String> {
    let placed = PlacedMemory {
        plans: vec![first_notifications()],
        crowded: Vec::new(),
    };
    let text = DomainMemoryText {
        placed: &placed,
        branches: &[branches],
        servers: &servers,
    };
    text.lines()
        .into_iter()
        .skip_while(|line| line != "memory now:")
        .collect()
}

#[test]
fn a_domain_shows_its_plan_apart_from_the_branches_and_the_memory_of_this_moment() {
    let request = MemoryRequest::new(nonzero!(2_097_152u64));
    let placed = PlacedMemory {
        plans: vec![first_seen(Some(request)), first_notifications()],
        crowded: vec![crowded()],
    };
    let branches = [live(LiveBranchCount::Running {
        counted: 12,
        uncounted: BTreeMap::new(),
    })];
    let servers = BTreeMap::from([(server("node-1"), holding())]);
    let text = DomainMemoryText {
        placed: &placed,
        branches: &branches,
        servers: &servers,
    };
    assert_eq!(
        text.lines(),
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
            "  server node-1: all domains hold 12MiB, room 1012MiB limited by data",
        ]
    );
}

#[test]
fn a_stopped_domain_has_no_live_branches() {
    assert_eq!(
        lines_about_now(
            live(LiveBranchCount::Stopped),
            BTreeMap::from([(server("node-1"), holding())])
        ),
        [
            "memory now:",
            "  live branches of by_tenant: none while the domain is stopped, MAX BRANCHES 2000",
            "  server node-1: all domains hold 12MiB, room 1012MiB limited by data",
        ]
    );
}

#[test]
fn what_nobody_could_count_or_measure_says_why() {
    let uncounted = BTreeMap::from([
        (Uncounted::WithoutServer, nonzero!(1u64)),
        (
            Uncounted::Unanswered {
                server: server("node-2"),
                reason: "the node is not live".to_string(),
            },
            nonzero!(2u64),
        ),
        (
            Uncounted::NotInstalled {
                server: server("node-3"),
            },
            nonzero!(1u64),
        ),
        (
            Uncounted::NotInstalled {
                server: server("node-4"),
            },
            nonzero!(3u64),
        ),
    ]);
    let gone = InspectedNodeMemory::Unavailable {
        reason: "the node is not live".to_string(),
    };
    assert_eq!(
        lines_about_now(
            live(LiveBranchCount::Running {
                counted: 7,
                uncounted,
            }),
            BTreeMap::from([(server("node-2"), gone)])
        ),
        [
            "memory now:",
            "  live branches of by_tenant: at least 7, MAX BRANCHES 2000",
            "    1 partition without a server",
            "    2 partitions on node-2 not counted: the node is not live",
            "    1 partition on node-3 not counted: node-3 has yet to install it",
            "    3 partitions on node-4 not counted: node-4 has yet to install them",
            "  server node-2: not known: the node is not live",
        ]
    );
}
