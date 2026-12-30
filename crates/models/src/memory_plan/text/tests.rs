//! Tests of the words an operator reads about a memory plan.

use std::collections::BTreeSet;

use nonzero_ext::nonzero;

use super::*;
use crate::{
    MemoryFigure, MemoryRequest, MemoryRoom, MemoryRoomBound, MissingMemoryFigure, ModelKind,
    ModelName, NodeMemoryPlanParts, NodeRef, NodeShortfall, PlanBasis, RelayName, RunningCopies,
    UnmeasuredReason,
};

const MIB: u64 = 1 << 20;

fn parametrizer() -> ParametrizerName {
    ParametrizerName::parse("by_tenant").expect("the test parametrizer name is valid")
}

fn server(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).expect("the test server name is valid")
}

fn relay(name: &str) -> RelayName {
    RelayName::parse(name).expect("the test relay name is valid")
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).expect("the test node name is valid"),
    )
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

/// Units that serve `branches` of `by_tenant`, when they serve any, on each of these servers.
fn run(
    range: PlannedUnitRange,
    branches: Option<u64>,
    servers: &[(&str, NonZeroU64)],
) -> PlannedUnitRun {
    let mut of_parametrizer = BTreeMap::new();
    if let Some(count) = branches {
        of_parametrizer.insert(parametrizer(), count);
    }
    let mut placed = BTreeMap::new();
    for (name, units) in servers {
        let units = UnitsOnServer {
            units: *units,
            added: units.get(),
        };
        placed.insert(server(name), units);
    }
    PlannedUnitRun {
        range,
        branches: of_parametrizer,
        partitions: BTreeMap::new(),
        servers: placed,
    }
}

fn text(parts: NodeMemoryPlanParts) -> NodeMemoryPlanText {
    NodeMemoryPlan::new(parts)
        .expect("the test plans count the branches they name")
        .text()
}

#[test]
fn a_plan_says_what_it_is_taken_from_and_how_it_comes_about() {
    let parts = NodeMemoryPlanParts {
        node: node(ModelKind::Deduplicator, "first_seen"),
        request: Some(MemoryRequest::new(nonzero!(2_097_152u64))),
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
    };
    let holdings = [
        "for each branch of by_tenant, remembered keys: no size limit",
        "for each branch of by_tenant, output to first_notifications: 1MiB",
    ];

    let requested = text(parts.clone());
    assert_eq!(
        requested.figure,
        "deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch of \
         by_tenant"
    );
    assert_eq!(
        requested.details,
        [
            "the most it can hold: at least 2000MiB",
            holdings[0],
            holdings[1],
            "partitions 0-1: 1000 branches of by_tenant each, planned 2000MiB each, on node-1 (2)",
        ]
    );

    let calculated = text(NodeMemoryPlanParts {
        request: None,
        ..parts
    });
    assert_eq!(
        calculated.figure,
        "deduplicator first_seen: planned at least 2000MiB, the most it can hold"
    );
    assert_eq!(
        calculated.details,
        [
            holdings[0],
            holdings[1],
            "partitions 0-1: 1000 branches of by_tenant each, planned at least 1000MiB each, on \
             node-1 (2)",
        ]
    );
}

#[test]
fn a_plan_without_partitions_shows_its_total_and_what_is_pending() {
    let orders = text(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, "orders"),
        request: Some(MemoryRequest::new(nonzero!(2_097_152u64))),
        copies: once_for_each_branch(),
        holdings: vec![output("incoming", per_branch())],
        units: PlannedUnits::AwaitingPartitions {
            units: None,
            branches: BTreeMap::from([(parametrizer(), 3_000)]),
        },
    });
    assert_eq!(
        orders.figure,
        "ingestor orders: planned 6000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant"
    );
    assert_eq!(
        orders.details,
        [
            "the most it can hold: 3000MiB",
            "for each branch of by_tenant, output to incoming: 1MiB",
            "its partitions are not known yet: 3000 branches of by_tenant in all, what each one \
             is planned to hold is pending",
        ]
    );
}

/// Two instances of an emitter that share three partitions of `by_tenant` out between them, gather
/// each partition on its own and keep error records for each branch.
#[test]
fn an_instance_says_which_partitions_it_gathers_input_from() {
    let served = |index, partitions, branches| PlannedUnitRun {
        partitions: BTreeMap::from([(parametrizer(), partitions)]),
        ..run(
            PlannedUnitRange::Instances {
                first: index,
                last: index,
            },
            branches,
            &[("node-1", nonzero!(1u64))],
        )
    };
    let collected = PlannedHolding {
        kind: PlannedHoldingKind::CollectedInput {
            relay: relay("incoming"),
        },
        per: HeldPer::Partition {
            parametrizer: parametrizer(),
        },
        limit: HoldingLimit::Bytes(MIB),
    };
    let failed = PlannedHolding {
        kind: PlannedHoldingKind::ErrorOutput {
            relay: relay("failed"),
            buffers: nonzero!(1u64),
        },
        per: per_branch(),
        limit: HoldingLimit::Bytes(MIB),
    };
    let sender = |holdings, runs| {
        text(NodeMemoryPlanParts {
            node: node(ModelKind::Emitter, "publish"),
            request: None,
            copies: once(),
            holdings,
            units: PlannedUnits::Scheduled { runs },
        })
    };
    let plain = sender(
        vec![collected.clone()],
        vec![served(0, 2, None), served(1, 1, None)],
    );
    assert_eq!(
        plain.figure,
        "emitter publish: planned 3MiB, the most it can hold"
    );
    assert_eq!(
        plain.details,
        [
            "for each partition of by_tenant, input collected from incoming: 1MiB",
            "instance 0: 2 partitions of by_tenant, planned 2MiB, on node-1",
            "instance 1: 1 partition of by_tenant, planned 1MiB, on node-1",
        ]
    );
    let with_errors = sender(vec![collected, failed], vec![served(0, 2, Some(5))]);
    assert_eq!(
        with_errors.details,
        [
            "for each partition of by_tenant, input collected from incoming: 1MiB",
            "for each branch of by_tenant, error records for failed: 1MiB",
            "instance 0: 5 branches of by_tenant and 2 partitions of by_tenant, planned 7MiB, on \
             node-1",
        ]
    );
}

#[test]
fn an_assessed_node_names_the_server_with_the_room_another_one_lacks() {
    let plan = NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, "http_orders"),
        request: None,
        copies: once(),
        holdings: vec![output("incoming", HeldPer::Unit)],
        units: PlannedUnits::Scheduled {
            runs: vec![run(
                PlannedUnitRange::Single,
                None,
                &[("node-1", nonzero!(1u64))],
            )],
        },
    })
    .expect("the test plan has one unit on one server");
    let of_plan = plan.text();
    let assessed = AssessedNode {
        plan,
        elsewhere: BTreeMap::from([(server("node-1"), server("node-2"))]),
    };
    let text = assessed.text();
    assert_eq!(text.figure, of_plan.figure);
    let (last, before) = text.details.split_last().expect("a plan has details");
    assert_eq!(before, of_plan.details);
    assert_eq!(last, "node-2 has the room for it that node-1 lacks");
}

/// The figure of an emitter that requests 1 MiB and declares no limit, and where its units run.
fn emitter(copies: RunningCopies, runs: Vec<PlannedUnitRun>) -> (String, Vec<String>) {
    let mut emitter = text(NodeMemoryPlanParts {
        node: node(ModelKind::Emitter, "publish"),
        request: Some(MemoryRequest::new(nonzero!(1_048_576u64))),
        copies,
        holdings: Vec::new(),
        units: PlannedUnits::Scheduled { runs },
    });
    assert_eq!(emitter.details.remove(0), "the most it can hold: 0B");
    (emitter.figure, emitter.details)
}

#[test]
fn a_request_says_what_it_is_for_and_each_unit_where_it_runs() {
    let single = run(
        PlannedUnitRange::Single,
        None,
        &[("node-1", nonzero!(1u64))],
    );
    let (figure, units) = emitter(once(), vec![single]);
    assert_eq!(
        figure,
        "emitter publish: planned 1MiB, by MEMORY REQUEST 1MiB"
    );
    assert_eq!(units, ["its one unit: planned 1MiB, on node-1"]);

    let instances = run(
        PlannedUnitRange::Instances { first: 0, last: 2 },
        None,
        &[("node-1", nonzero!(1u64)), ("node-2", nonzero!(1u64))],
    );
    let (figure, units) = emitter(once(), vec![instances]);
    assert_eq!(
        figure,
        "emitter publish: planned 3MiB, by MEMORY REQUEST 1MiB for each unit"
    );
    assert_eq!(
        units,
        ["instances 0-2: planned 1MiB each, on node-1 (1), node-2 (1), 1 without a server"]
    );

    let copies = RunningCopies {
        outside_branches: true,
        ..once_for_each_branch()
    };
    let (figure, units) = emitter(copies, vec![run(PlannedUnitRange::Single, Some(1), &[])]);
    assert_eq!(
        figure,
        "emitter publish: planned 2MiB, by MEMORY REQUEST 1MiB for each branch of by_tenant, and \
         once outside every branch"
    );
    assert_eq!(
        units,
        ["its one unit: 1 branch of by_tenant, planned 2MiB, without a server"]
    );
}

#[test]
fn a_node_that_every_server_runs_names_each_of_them() {
    let endpoint = text(NodeMemoryPlanParts {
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
        endpoint.figure,
        "ingestor http_orders: planned 2MiB, the most it can hold"
    );
    assert_eq!(
        endpoint.details,
        [
            "for each unit, output to incoming: 1MiB",
            "its one unit: planned 1MiB, on node-1, node-2",
        ]
    );
}

#[test]
fn a_missing_limit_names_what_would_set_one() {
    let of_junction = UnlimitedHolding::WrittenWithoutLimit {
        writer: node(ModelKind::Junction, "forward"),
    };
    let holdings = vec![
        unlimited(
            PlannedHoldingKind::RouteOutput {
                relay: relay("sent"),
                buffers: nonzero!(2u64),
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
    let mixed = text(NodeMemoryPlanParts {
        node: node(ModelKind::WindowProcessor, "totals"),
        request: None,
        copies: once(),
        holdings,
        units: PlannedUnits::Scheduled {
            runs: vec![run(PlannedUnitRange::Single, None, &[])],
        },
    });
    assert_eq!(
        mixed.figure,
        "window processor totals: planned at least 1MiB, the most it can hold"
    );
    assert_eq!(
        mixed.details,
        [
            "once, output to sent in 2 buffers: no size limit, because FLUSH IMMEDIATE passes on \
             batches of any size",
            "once, input collected from incoming: no size limit, because COLLECT FOR has no MAX \
             BATCH SIZE",
            "once, window state: no size limit, because it has no MAX STATE SIZE",
            "once, 3 batches for its consumers: no size limit, because junction forward can write \
             batches of any size",
            "once, input kept while paused: at least 1MiB",
            "its one unit: planned at least 1MiB, without a server",
        ]
    );
}

#[test]
fn everything_a_node_holds_has_words_of_its_own() {
    let mut words = BTreeSet::new();
    for kind in [
        PlannedHoldingKind::RouteOutput {
            relay: relay("sent"),
            buffers: nonzero!(1u64),
        },
        PlannedHoldingKind::ErrorOutput {
            relay: relay("failed"),
            buffers: nonzero!(1u64),
        },
        PlannedHoldingKind::ErrorOutput {
            relay: relay("failed"),
            buffers: nonzero!(2u64),
        },
        PlannedHoldingKind::CollectedInput {
            relay: relay("incoming"),
        },
        PlannedHoldingKind::WaitingInput,
        PlannedHoldingKind::Emission,
        PlannedHoldingKind::EmittedRows,
        PlannedHoldingKind::RelayBatches {
            capacity: nonzero!(1u64),
        },
        PlannedHoldingKind::MaterializedRow,
        PlannedHoldingKind::RememberedKeys,
        PlannedHoldingKind::OrderingKeys,
        PlannedHoldingKind::WaitingRecords,
        PlannedHoldingKind::WindowState,
        PlannedHoldingKind::CarriedState,
        PlannedHoldingKind::GuestMemory,
        PlannedHoldingKind::GuestTables { elements: 64 },
        PlannedHoldingKind::GuestSaves {
            saves: nonzero!(1u64),
        },
        PlannedHoldingKind::GuestSaves {
            saves: nonzero!(2u64),
        },
        PlannedHoldingKind::UndecidedInput,
        PlannedHoldingKind::PausedInput,
        PlannedHoldingKind::HashMapRows,
    ] {
        words.insert(kind.to_string());
    }
    assert_eq!(
        words.iter().map(String::as_str).collect::<Vec<_>>(),
        [
            "1 batch for its consumers",
            "1 save of guest state",
            "2 saves of guest state",
            "carried state",
            "error records for failed",
            "error records for failed in 2 buffers",
            "guest memory",
            "guest tables with 64 elements",
            "input collected from incoming",
            "input kept while paused",
            "input the guest has not decided",
            "input waiting for required state",
            "newest row",
            "ordering keys",
            "output to sent",
            "records before they are sent",
            "records waiting for a match",
            "remembered keys",
            "rows",
            "rows kept for its error arms",
            "window state",
        ]
    );
}

fn room(bytes: u64, missing: Vec<MissingMemoryFigure>) -> MemoryRoom {
    MemoryRoom {
        bytes,
        bound: MemoryRoomBound::Data,
        missing,
    }
}

#[test]
fn a_server_shows_what_is_planned_beside_its_room() {
    let incomplete = vec![MissingMemoryFigure {
        figure: MemoryFigure::AvailableRam,
        reason: UnmeasuredReason::NotReported,
    }];
    let name = server("node-1");
    for (room, planned, line) in [
        (
            PlannedServerRoom::Read(room(1_024 * MIB, Vec::new())),
            PlannedMemory::Exactly(1_024 * MIB),
            "server node-1: planned 1GiB, room 1GiB limited by data",
        ),
        (
            PlannedServerRoom::Read(room(1_024 * MIB, Vec::new())),
            PlannedMemory::AtLeast(2_001 * MIB),
            "server node-1: planned at least 2001MiB, room 1GiB limited by data, short by at \
             least 977MiB",
        ),
        (
            PlannedServerRoom::Read(room(2_048 * MIB, incomplete)),
            PlannedMemory::NOTHING,
            "server node-1: planned 0B, room 2GiB limited by data (incomplete)",
        ),
        (
            PlannedServerRoom::NotRead {
                reason: "the node is not live".to_string(),
            },
            PlannedMemory::Exactly(MIB),
            "server node-1: planned 1MiB, room not known: the node is not live",
        ),
    ] {
        let assessed = AssessedServer {
            server: &name,
            room: &room,
            planned,
        };
        assert_eq!(assessed.to_string(), line);
    }
}

#[test]
fn a_shortfall_reads_like_the_server_it_is_about() {
    let shortfall = ServerShortfall {
        server: server("node-1"),
        room: room(1_024 * MIB, Vec::new()),
        nodes: vec![NodeShortfall {
            node: node(ModelKind::Relay, "orders"),
            units: nonzero!(1u64),
            planned: PlannedMemory::Exactly(1_025 * MIB),
            basis: PlanBasis::Maximum,
            elsewhere: None,
        }],
    };
    assert_eq!(
        shortfall.to_string(),
        "server node-1: planned 1025MiB, room 1GiB limited by data, short by 1MiB"
    );
}

#[test]
fn a_crowded_parametrizer_says_how_many_branches_it_can_hold() {
    let crowded = CrowdedParametrizer {
        parametrizer: parametrizer(),
        partitions: nonzero!(5u16),
        max_branches: nonzero!(3u64),
    };
    assert_eq!(
        crowded.to_string(),
        "parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition holds at \
         least one branch, so it can hold 5"
    );
}
