//! Tests of the figures a memory plan works out.

use nervix_arbitrary::{Arbitrary, Domain};
use nonzero_ext::nonzero;

use super::*;
use crate::{BranchShares, MemoryRoomBound, ModelKind, ResolvedParametrizerPartitions};

const MIB: u64 = 1 << 20;

fn parametrizer(name: &str) -> ParametrizerName {
    ParametrizerName::parse(name).expect("the test parametrizer name is valid")
}

fn server(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).expect("the test server name is valid")
}

fn relay(name: &str) -> RelayName {
    RelayName::parse(name).expect("the test relay name is valid")
}

fn deduplicator() -> NodeRef {
    NodeRef::new(
        ModelKind::Deduplicator,
        crate::ModelName::parse("first_seen").expect("the test node name is valid"),
    )
}

fn per_branch() -> HeldPer {
    HeldPer::Branch {
        parametrizer: parametrizer("by_tenant"),
    }
}

/// A route that sends at one mebibyte.
fn output(per: HeldPer) -> PlannedHolding {
    PlannedHolding {
        kind: PlannedHoldingKind::RouteOutput {
            relay: relay("first_notifications"),
            buffers: nonzero!(1u64),
        },
        per,
        limit: HoldingLimit::Bytes(MIB),
    }
}

/// The keys a deduplicator remembers, which nothing limits.
fn keys() -> PlannedHolding {
    PlannedHolding {
        kind: PlannedHoldingKind::RememberedKeys,
        per: per_branch(),
        limit: HoldingLimit::Unlimited {
            known_bytes: 0,
            because: UnlimitedHolding::NoLimitToDeclare,
        },
    }
}

fn branches(count: u64) -> BTreeMap<ParametrizerName, u64> {
    BTreeMap::from([(parametrizer("by_tenant"), count)])
}

/// An emitter that gathers up to 8 MiB of each partition it reads and 1 MiB of records it sends.
fn emitter(request: Option<MemoryRequest>, units: PlannedUnits) -> NodeMemoryPlanParts {
    NodeMemoryPlanParts {
        node: NodeRef::new(
            ModelKind::Emitter,
            crate::ModelName::parse("send_notifications").expect("the test node name is valid"),
        ),
        request,
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings: vec![
            PlannedHolding {
                kind: PlannedHoldingKind::CollectedInput {
                    relay: relay("notifications"),
                },
                per: HeldPer::Partition {
                    parametrizer: parametrizer("by_tenant"),
                },
                limit: HoldingLimit::Bytes(8 * MIB),
            },
            PlannedHolding {
                kind: PlannedHoldingKind::Emission,
                per: HeldPer::Unit,
                limit: HoldingLimit::Bytes(MIB),
            },
        ],
        units,
    }
}

/// Instance `index` of an emitter, which reads `partitions` partitions of `by_tenant`.
fn instance(index: u64, partitions: u64) -> PlannedUnitRun {
    PlannedUnitRun {
        range: PlannedUnitRange::Instances {
            first: index,
            last: index,
        },
        branches: BTreeMap::new(),
        partitions: BTreeMap::from([(parametrizer("by_tenant"), partitions)]),
        servers: on(&[("node-1", NonZeroU64::MIN, 1)]),
    }
}

fn on(servers: &[(&str, NonZeroU64, u64)]) -> BTreeMap<ClusterNodeName, UnitsOnServer> {
    servers
        .iter()
        .map(|(name, units, added)| {
            (
                server(name),
                UnitsOnServer {
                    units: *units,
                    added: *added,
                },
            )
        })
        .collect()
}

fn branch_copies() -> RunningCopies {
    RunningCopies {
        parametrizers: BTreeSet::from([parametrizer("by_tenant")]),
        outside_branches: false,
    }
}

fn request(mebibytes: u64) -> MemoryRequest {
    MemoryRequest::new(NonZeroU64::new(mebibytes * MIB).expect("the test request is positive"))
}

/// The plan of a deduplicator over the partitions of `by_tenant`, whose `MAX BRANCHES` is `total`,
/// with every unit added to `node-1`.
fn partitioned(
    total: NonZeroU64,
    partitions: u16,
    request: Option<MemoryRequest>,
    holdings: Vec<PlannedHolding>,
) -> NodeMemoryPlan {
    let layout = ResolvedParametrizerPartitions::Direct(
        NonZeroU16::new(partitions).expect("the test partition count is positive"),
    );
    let runs = BranchShares::new(total, layout)
        .groups()
        .into_iter()
        .map(|group| {
            let range = PlannedUnitRange::Partitions {
                first: group.first,
                last: group.last,
            };
            let units = range.checked_count().expect("the group holds a partition");
            PlannedUnitRun {
                range,
                branches: branches(group.share.get()),
                partitions: BTreeMap::new(),
                servers: on(&[("node-1", units, units.get())]),
            }
        })
        .collect();
    plan(request, holdings, PlannedUnits::Scheduled { runs })
}

fn plan(
    request: Option<MemoryRequest>,
    holdings: Vec<PlannedHolding>,
    units: PlannedUnits,
) -> NodeMemoryPlan {
    NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: deduplicator(),
        request,
        copies: branch_copies(),
        holdings,
        units,
    })
    .expect("the test plan is complete")
}

fn room(bytes: u64) -> PlannedServerRoom {
    PlannedServerRoom::Read(MemoryRoom {
        bytes,
        bound: MemoryRoomBound::Data,
        missing: Vec::new(),
    })
}

fn assessed(
    plan: NodeMemoryPlan,
    servers: BTreeMap<ClusterNodeName, PlannedServerRoom>,
) -> MemoryAssessment {
    MemoryAssessment {
        nodes: vec![AssessedNode {
            plan,
            elsewhere: BTreeMap::new(),
        }],
        servers,
        crowded: Vec::new(),
    }
}

fn runs(plan: &NodeMemoryPlan) -> &[PlannedUnitRun] {
    let PlannedUnits::Scheduled { runs } = plan.units() else {
        panic!("the test plan has scheduled units");
    };
    runs
}

#[test]
fn a_request_is_planned_for_every_branch_of_a_partition_and_comes_to_one_total() {
    let two = partitioned(
        nonzero!(2_000u64),
        2,
        Some(request(2)),
        vec![output(per_branch())],
    );
    assert_eq!(runs(&two).len(), 1);
    assert_eq!(
        two.unit_planned(&runs(&two)[0]),
        PlannedMemory::Exactly(2_000 * MIB),
        "each of two partitions serves 1,000 branches"
    );
    assert_eq!(two.planned(), PlannedMemory::Exactly(4_000 * MIB));
    assert_eq!(two.basis(), PlanBasis::Request);
    assert_eq!(
        two.maximum(),
        PlannedMemory::Exactly(2_000 * MIB),
        "the most it holds stays readable beside the request"
    );

    let four = partitioned(
        nonzero!(2_000u64),
        4,
        Some(request(2)),
        vec![output(per_branch())],
    );
    assert_eq!(
        four.unit_planned(&runs(&four)[0]),
        PlannedMemory::Exactly(1_000 * MIB)
    );
    assert_eq!(
        four.planned(),
        PlannedMemory::Exactly(4_000 * MIB),
        "more partitions divide the same total"
    );
}

#[test]
fn an_uneven_share_plans_the_first_partitions_with_one_branch_more() {
    let plan = partitioned(nonzero!(10u64), 4, Some(request(1)), Vec::new());
    let planned = runs(&plan)
        .iter()
        .map(|run| (run.range, plan.unit_planned(run)))
        .collect::<Vec<_>>();
    assert_eq!(
        planned,
        vec![
            (
                PlannedUnitRange::Partitions { first: 0, last: 1 },
                PlannedMemory::Exactly(3 * MIB)
            ),
            (
                PlannedUnitRange::Partitions { first: 2, last: 3 },
                PlannedMemory::Exactly(2 * MIB)
            ),
        ]
    );
    assert_eq!(plan.planned(), PlannedMemory::Exactly(10 * MIB));
}

#[test]
fn without_a_request_the_most_the_declared_limits_allow_is_planned() {
    let plan = partitioned(
        nonzero!(2_000u64),
        1,
        None,
        vec![output(per_branch()), output(HeldPer::Unit)],
    );
    assert_eq!(plan.basis(), PlanBasis::Maximum);
    assert_eq!(plan.planned(), PlannedMemory::Exactly(2_001 * MIB));
}

#[test]
fn something_without_a_limit_makes_the_figure_a_lower_bound() {
    let plan = partitioned(
        nonzero!(2_000u64),
        1,
        None,
        vec![output(per_branch()), keys()],
    );
    assert_eq!(plan.planned(), PlannedMemory::AtLeast(2_000 * MIB));
    assert_eq!(plan.planned().to_string(), "at least 2000MiB");

    let requested = partitioned(nonzero!(2_000u64), 1, Some(request(1)), vec![keys()]);
    assert_eq!(
        requested.planned(),
        PlannedMemory::Exactly(2_000 * MIB),
        "a request is planned as it is written, whatever the node could hold"
    );
    assert_eq!(requested.maximum(), PlannedMemory::AtLeast(0));
}

#[test]
fn a_relay_holds_as_many_of_its_largest_batches_as_its_capacity() {
    let batches = |limit| {
        partitioned(
            nonzero!(2_000u64),
            2,
            None,
            vec![PlannedHolding {
                kind: PlannedHoldingKind::RelayBatches {
                    capacity: nonzero!(4u64),
                },
                per: HeldPer::Unit,
                limit,
            }],
        )
    };
    assert_eq!(
        batches(HoldingLimit::Bytes(MIB)).planned(),
        PlannedMemory::Exactly(8 * MIB),
        "each of two partitions keeps four batches, whatever its branches"
    );
    assert_eq!(
        batches(HoldingLimit::Bytes(u64::MAX)).planned(),
        PlannedMemory::AtLeast(u64::MAX),
        "a capacity past what 64 bits hold is a lower bound, never a wrapped number"
    );
}

#[test]
fn a_limit_counts_for_each_buffer_and_each_save() {
    let relay = relay("first_notifications");
    for kind in [
        PlannedHoldingKind::RouteOutput {
            relay: relay.clone(),
            buffers: nonzero!(3u64),
        },
        PlannedHoldingKind::ErrorOutput {
            relay,
            buffers: nonzero!(3u64),
        },
        PlannedHoldingKind::GuestSaves {
            saves: nonzero!(3u64),
        },
    ] {
        let holding = PlannedHolding {
            kind,
            per: per_branch(),
            limit: HoldingLimit::Bytes(MIB),
        };
        assert_eq!(
            holding.maximum(),
            PlannedMemory::Exactly(3 * MIB),
            "{:?}",
            holding.kind
        );
    }
}

#[test]
fn a_guest_without_tables_holds_nothing_for_them() {
    let tables = |elements| PlannedHolding {
        kind: PlannedHoldingKind::GuestTables { elements },
        per: per_branch(),
        limit: HoldingLimit::Bytes(8),
    };
    assert_eq!(tables(0).maximum(), PlannedMemory::NOTHING);
    assert_eq!(tables(1_024).maximum(), PlannedMemory::Exactly(8_192));
}

#[test]
fn an_instance_that_serves_no_partition_holds_nothing_for_a_branch() {
    let plan = plan(
        None,
        vec![keys(), output(HeldPer::Unit)],
        PlannedUnits::Scheduled {
            runs: vec![PlannedUnitRun {
                range: PlannedUnitRange::Instances { first: 2, last: 3 },
                branches: branches(0),
                partitions: BTreeMap::new(),
                servers: BTreeMap::new(),
            }],
        },
    );
    assert_eq!(
        plan.planned(),
        PlannedMemory::Exactly(2 * MIB),
        "keys without a limit are not held for branches that never come"
    );
}

#[test]
fn what_an_instance_gathers_counts_for_each_partition_it_reads() {
    let units = PlannedUnits::Scheduled {
        runs: vec![instance(0, 2), instance(1, 1), instance(2, 0)],
    };
    let calculated = NodeMemoryPlan::new(emitter(None, units.clone()))
        .expect("the plan counts the partitions it names");
    let planned = |plan: &NodeMemoryPlan, index| {
        plan.planned_for(Unit::try_instance(index).expect("the test instance is addressable"))
    };
    assert_eq!(
        planned(&calculated, 0),
        Some(PlannedMemory::Exactly(17 * MIB)),
        "it gathers each of its two partitions on its own"
    );
    assert_eq!(
        planned(&calculated, 1),
        Some(PlannedMemory::Exactly(9 * MIB))
    );
    assert_eq!(
        planned(&calculated, 2),
        Some(PlannedMemory::Exactly(MIB)),
        "an instance no partition is dealt to gathers nothing"
    );
    assert_eq!(calculated.planned(), PlannedMemory::Exactly(27 * MIB));

    let requested = NodeMemoryPlan::new(emitter(Some(request(2)), units))
        .expect("the plan counts the partitions it names");
    assert_eq!(requested.planned(), PlannedMemory::Exactly(6 * MIB));
    assert_eq!(requested.maximum(), PlannedMemory::Exactly(27 * MIB));
}

#[test]
fn a_unit_is_planned_with_the_branches_of_its_own_range() {
    let plan = partitioned(nonzero!(10u64), 4, Some(request(1)), Vec::new());
    assert_eq!(
        plan.planned_for(Unit::partition(1)),
        Some(PlannedMemory::Exactly(3 * MIB))
    );
    assert_eq!(
        plan.planned_for(Unit::partition(2)),
        Some(PlannedMemory::Exactly(2 * MIB))
    );
    assert_eq!(plan.planned_for(Unit::partition(4)), None);
    assert_eq!(plan.planned_for(Unit::SINGLE), None);
}

#[test]
fn work_outside_every_branch_is_requested_once() {
    let once = NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: deduplicator(),
        request: Some(request(3)),
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings: vec![output(HeldPer::Unit)],
        units: PlannedUnits::Scheduled {
            runs: vec![PlannedUnitRun {
                range: PlannedUnitRange::Single,
                branches: BTreeMap::new(),
                partitions: BTreeMap::new(),
                servers: on(&[("node-1", NonZeroU64::MIN, 1)]),
            }],
        },
    })
    .expect("the test plan is complete");
    assert_eq!(once.planned(), PlannedMemory::Exactly(3 * MIB));
    assert_eq!(once.maximum(), PlannedMemory::Exactly(MIB));
}

#[test]
fn a_node_every_server_runs_is_planned_on_each_of_them() {
    let run = PlannedUnitRun {
        range: PlannedUnitRange::Single,
        branches: branches(10),
        partitions: BTreeMap::new(),
        servers: on(&[
            ("node-1", NonZeroU64::MIN, 1),
            ("node-2", NonZeroU64::MIN, 1),
            ("node-3", NonZeroU64::MIN, 1),
        ]),
    };
    assert_eq!(run.unplaced(), 0);
    assert_eq!(run.planned_units(), 3);
    let plan = plan(
        None,
        vec![output(per_branch())],
        PlannedUnits::Scheduled { runs: vec![run] },
    );
    assert_eq!(
        plan.planned_on(&server("node-2")),
        PlannedMemory::Exactly(10 * MIB)
    );
    assert_eq!(plan.planned(), PlannedMemory::Exactly(30 * MIB));
}

#[test]
fn a_unit_no_server_runs_yet_is_part_of_the_total_and_of_no_server() {
    let run = PlannedUnitRun {
        range: PlannedUnitRange::Partitions { first: 0, last: 2 },
        branches: branches(5),
        partitions: BTreeMap::new(),
        servers: on(&[("node-1", NonZeroU64::MIN, 1)]),
    };
    assert_eq!(run.unplaced(), 2);
    let plan = plan(
        None,
        vec![output(per_branch())],
        PlannedUnits::Scheduled { runs: vec![run] },
    );
    assert_eq!(plan.planned(), PlannedMemory::Exactly(15 * MIB));
    assert_eq!(
        plan.planned_on(&server("node-1")),
        PlannedMemory::Exactly(5 * MIB)
    );
    assert_eq!(plan.planned_on(&server("node-2")), PlannedMemory::NOTHING);
}

#[test]
fn a_node_that_waits_for_its_partitions_shows_its_total_and_a_warning() {
    let waiting = PlannedUnits::AwaitingPartitions {
        units: None,
        branches: branches(3_000),
    };
    let requested = plan(Some(request(2)), Vec::new(), waiting.clone());
    assert_eq!(requested.planned(), PlannedMemory::Exactly(6_000 * MIB));

    let held_once = plan(
        None,
        vec![output(per_branch()), output(HeldPer::Unit)],
        waiting,
    );
    assert_eq!(
        held_once.planned(),
        PlannedMemory::AtLeast(3_001 * MIB),
        "each partition holds one more of what a unit holds once, and their number is unknown"
    );

    let warnings = assessed(requested, BTreeMap::from([(server("node-1"), room(MIB))])).warnings();
    assert_eq!(
        warnings.awaiting,
        vec![AwaitingMemory {
            node: deduplicator(),
            planned: PlannedMemory::Exactly(6_000 * MIB),
            basis: PlanBasis::Request,
        }]
    );
    assert!(
        warnings.shortfalls.is_empty(),
        "no server is known to run a partition yet"
    );
}

#[test]
fn a_node_that_holds_nothing_has_nothing_pending() {
    let waiting = PlannedUnits::AwaitingPartitions {
        units: None,
        branches: branches(3_000),
    };
    let nothing = plan(None, Vec::new(), waiting.clone());
    assert_eq!(nothing.planned(), PlannedMemory::NOTHING);
    assert_eq!(assessed(nothing, BTreeMap::new()).warnings().awaiting, []);

    let unlimited = plan(
        None,
        vec![PlannedHolding {
            kind: PlannedHoldingKind::RememberedKeys,
            per: per_branch(),
            limit: HoldingLimit::Unlimited {
                known_bytes: 0,
                because: UnlimitedHolding::NoLimitToDeclare,
            },
        }],
        waiting,
    );
    assert_eq!(
        assessed(unlimited, BTreeMap::new()).warnings().awaiting,
        [AwaitingMemory {
            node: deduplicator(),
            planned: PlannedMemory::AtLeast(0),
            basis: PlanBasis::Maximum,
        }],
        "it can hold something, and nothing limits how much"
    );
}

#[test]
fn an_emitter_that_waits_for_its_partitions_already_knows_how_many_instances_it_has() {
    let waiting = |request| {
        let units = PlannedUnits::AwaitingPartitions {
            units: Some(nonzero!(3u64)),
            branches: BTreeMap::new(),
        };
        NodeMemoryPlan::new(emitter(request, units)).expect("the test plan is complete")
    };
    let instance = Unit::try_instance(1).expect("the test instance is addressable");

    let calculated = waiting(None);
    assert_eq!(
        calculated.planned(),
        PlannedMemory::AtLeast(11 * MIB),
        "each of three instances has a buffer of its own, and between them they gather one \
         partition at least"
    );
    assert_eq!(
        calculated.planned_for(instance),
        None,
        "how many of the partitions reach one instance is not known"
    );

    let requested = waiting(Some(request(2)));
    assert_eq!(requested.planned(), PlannedMemory::Exactly(6 * MIB));
    assert_eq!(
        requested.planned_for(instance),
        Some(PlannedMemory::Exactly(2 * MIB)),
        "a request for one instance is the same whatever it serves"
    );
    assert_eq!(requested.maximum(), PlannedMemory::AtLeast(11 * MIB));

    let per_branch_request = plan(
        Some(request(2)),
        Vec::new(),
        PlannedUnits::AwaitingPartitions {
            units: None,
            branches: branches(3_000),
        },
    );
    assert_eq!(
        per_branch_request.planned_for(Unit::partition(0)),
        None,
        "a request for each branch needs the share of the partition"
    );
}

#[test]
fn a_plan_that_fills_the_room_exactly_fits_and_one_byte_more_does_not() {
    let plan = partitioned(nonzero!(2_000u64), 1, None, vec![output(per_branch())]);
    let exact = assessed(
        plan.clone(),
        BTreeMap::from([(server("node-1"), room(2_000 * MIB))]),
    );
    assert!(exact.warnings().is_empty());

    let short = assessed(
        plan,
        BTreeMap::from([(server("node-1"), room(2_000 * MIB - 1))]),
    )
    .warnings();
    assert_eq!(short.shortfalls.len(), 1);
    assert_eq!(
        short.shortfalls[0].short_by(),
        Some(PlannedMemory::Exactly(1))
    );
}

#[test]
fn a_lower_bound_that_fits_raises_no_warning() {
    let plan = partitioned(nonzero!(2u64), 1, None, vec![output(per_branch()), keys()]);
    let warnings = assessed(plan, BTreeMap::from([(server("node-1"), room(2 * MIB))])).warnings();
    assert!(
        warnings.is_empty(),
        "what is known fits, and nothing is known of the rest"
    );
}

#[test]
fn a_server_without_a_reading_is_never_called_short() {
    let plan = partitioned(nonzero!(2_000u64), 1, None, vec![output(per_branch())]);
    let warnings = assessed(
        plan,
        BTreeMap::from([(
            server("node-1"),
            PlannedServerRoom::NotRead {
                reason: "the node left".to_string(),
            },
        )]),
    )
    .warnings();
    assert!(warnings.is_empty());
}

#[test]
fn a_later_change_finds_the_room_this_one_leaves() {
    let unread = PlannedServerRoom::NotRead {
        reason: "the node left".to_string(),
    };
    let run = PlannedUnitRun {
        range: PlannedUnitRange::Partitions { first: 0, last: 3 },
        branches: branches(100),
        partitions: BTreeMap::new(),
        servers: on(&[
            ("node-1", nonzero!(1u64), 1),
            ("node-2", nonzero!(2u64), 2),
            ("node-4", nonzero!(1u64), 1),
        ]),
    };
    let known = vec![output(per_branch())];
    let mut partly_known = known.clone();
    partly_known.push(keys());
    for holdings in [known, partly_known] {
        let assessment = assessed(
            plan(
                None,
                holdings,
                PlannedUnits::Scheduled {
                    runs: vec![run.clone()],
                },
            ),
            BTreeMap::from([
                (server("node-1"), room(100 * MIB + 1)),
                (server("node-2"), room(200 * MIB - 1)),
                (server("node-3"), room(1_024 * MIB)),
                (server("node-4"), unread.clone()),
            ]),
        );
        assert_eq!(
            assessment.rooms_left(),
            BTreeMap::from([
                (server("node-1"), room(1)),
                (server("node-2"), room(0)),
                (server("node-3"), room(1_024 * MIB)),
                (server("node-4"), unread.clone()),
            ]),
            "a server keeps what is not planned for, and one that is short has nothing left"
        );
    }
}

#[test]
fn a_warning_names_what_the_change_adds_and_the_server_with_room_for_it() {
    let run = PlannedUnitRun {
        range: PlannedUnitRange::Partitions { first: 0, last: 3 },
        branches: branches(500),
        partitions: BTreeMap::new(),
        servers: on(&[("node-1", nonzero!(3u64), 2), ("node-2", nonzero!(1u64), 0)]),
    };
    let plan = plan(
        None,
        vec![output(per_branch())],
        PlannedUnits::Scheduled { runs: vec![run] },
    );
    let assessment = MemoryAssessment {
        nodes: vec![AssessedNode {
            plan,
            elsewhere: BTreeMap::from([(server("node-1"), server("node-3"))]),
        }],
        servers: BTreeMap::from([
            (server("node-1"), room(600 * MIB)),
            (server("node-2"), room(0)),
            (server("node-3"), room(1_024 * MIB)),
        ]),
        crowded: Vec::new(),
    };
    let warnings = assessment.warnings();
    let [short] = warnings.shortfalls.as_slice() else {
        panic!("only the server the change adds units to is short: {warnings:?}");
    };
    assert_eq!(short.server, server("node-1"));
    assert_eq!(short.planned(), PlannedMemory::Exactly(1_000 * MIB));
    assert_eq!(short.short_by(), Some(PlannedMemory::Exactly(400 * MIB)));
    assert_eq!(
        short.nodes,
        vec![NodeShortfall {
            node: deduplicator(),
            units: nonzero!(2u64),
            planned: PlannedMemory::Exactly(1_000 * MIB),
            basis: PlanBasis::Maximum,
            elsewhere: Some(server("node-3")),
        }]
    );
}

#[test]
fn a_sum_past_64_bits_reads_as_the_most_64_bits_hold() {
    let largest = MemoryRequest::new(NonZeroU64::MAX);
    let one = partitioned(NonZeroU64::MIN, 1, Some(largest), Vec::new());
    assert_eq!(
        one.planned(),
        PlannedMemory::Exactly(u64::MAX),
        "one branch at the largest request still has an exact figure"
    );
    let two = partitioned(nonzero!(2u64), 1, Some(largest), Vec::new());
    assert_eq!(two.planned(), PlannedMemory::AtLeast(u64::MAX));
    assert_eq!(two.planned().to_string(), "at least 16777215.99TiB");
    assert_eq!(
        two.planned().beyond(MIB),
        Some(PlannedMemory::AtLeast(u64::MAX - MIB))
    );
}

#[test]
fn units_join_a_range_only_right_after_its_last_one() {
    let first = PlannedUnitRange::of(Unit::partition(4));
    assert_eq!(first.to_string(), "partition 4");
    let joined = first
        .followed_by(Unit::partition(5))
        .expect("partition 5 follows partition 4");
    assert_eq!(joined, PlannedUnitRange::Partitions { first: 4, last: 5 });
    assert_eq!(joined.to_string(), "partitions 4-5");
    assert_eq!(joined.followed_by(Unit::partition(7)), None);
    assert_eq!(joined.followed_by(Unit::SINGLE), None);
    let instance = |index| Unit::try_instance(index).expect("the test index is small");
    assert_eq!(joined.followed_by(instance(6)), None);
    assert_eq!(PlannedUnitRange::Single.followed_by(Unit::SINGLE), None);
    assert_eq!(
        PlannedUnitRange::of(instance(0)).followed_by(instance(1)),
        Some(PlannedUnitRange::Instances { first: 0, last: 1 })
    );
}

#[test]
fn a_plan_that_contradicts_itself_is_refused() {
    let parts = |units| NodeMemoryPlanParts {
        node: deduplicator(),
        request: None,
        copies: branch_copies(),
        holdings: vec![output(per_branch())],
        units,
    };
    let refusal = |units| {
        NodeMemoryPlan::new(parts(units))
            .expect_err("the plan contradicts itself")
            .current_context()
            .clone()
    };
    let one_run = |run| PlannedUnits::Scheduled { runs: vec![run] };

    let nameless = one_run(PlannedUnitRun {
        range: PlannedUnitRange::Single,
        branches: BTreeMap::new(),
        partitions: BTreeMap::new(),
        servers: BTreeMap::new(),
    });
    assert_eq!(
        refusal(nameless),
        MemoryPlanError::BranchesMissing {
            node: deduplicator(),
            parametrizer: parametrizer("by_tenant"),
        }
    );
    assert_eq!(
        refusal(PlannedUnits::AwaitingPartitions {
            units: None,
            branches: BTreeMap::new()
        }),
        MemoryPlanError::BranchesMissing {
            node: deduplicator(),
            parametrizer: parametrizer("by_tenant"),
        }
    );
    let uncounted = emitter(
        None,
        one_run(PlannedUnitRun {
            partitions: BTreeMap::new(),
            ..instance(0, 1)
        }),
    );
    let sender = uncounted.node.clone();
    assert_eq!(
        NodeMemoryPlan::new(uncounted)
            .expect_err("the plan names a parametrizer whose partitions it does not count")
            .current_context(),
        &MemoryPlanError::PartitionsMissing {
            node: sender,
            parametrizer: parametrizer("by_tenant"),
        }
    );
    let backwards = PlannedUnitRange::Partitions { first: 3, last: 2 };
    let reversed = one_run(PlannedUnitRun {
        range: backwards,
        branches: branches(1),
        partitions: BTreeMap::new(),
        servers: BTreeMap::new(),
    });
    assert_eq!(
        refusal(reversed),
        MemoryPlanError::UncountableUnits {
            node: deduplicator(),
            range: backwards,
        }
    );
    let crowded = one_run(PlannedUnitRun {
        range: PlannedUnitRange::Single,
        branches: branches(1),
        partitions: BTreeMap::new(),
        servers: on(&[("node-1", NonZeroU64::MIN, 2)]),
    });
    assert_eq!(
        refusal(crowded),
        MemoryPlanError::MoreAddedThanPlaced {
            node: deduplicator(),
            server: server("node-1"),
        }
    );
}

/// A stored or transmitted plan answers for its figures as a new one does, so parts that describe no
/// plan never come back as one.
#[test]
fn a_plan_that_contradicts_itself_is_refused_when_it_is_read_back() {
    let complete = partitioned(
        nonzero!(2_001u64),
        2,
        Some(request(2)),
        vec![output(per_branch()), keys()],
    );
    let json = serde_json::to_string(&complete).expect("the plan has a JSON form");
    assert_eq!(
        serde_json::from_str::<NodeMemoryPlan>(&json).expect("the plan reads back"),
        complete
    );
    let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&complete).expect("the plan archives");
    assert_eq!(
        rkyv::from_bytes::<NodeMemoryPlan, rkyv::rancor::Error>(&archive)
            .expect("the archived plan reads back"),
        complete
    );

    let mut contradicting = complete;
    contradicting.parts.units = PlannedUnits::AwaitingPartitions {
        units: None,
        branches: BTreeMap::new(),
    };
    let expected = "the memory plan of DEDUPLICATOR 'first_seen' names parametrizer 'by_tenant' \
                    without its branches";
    let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&contradicting).expect("the parts archive");
    let refusal = rkyv::from_bytes::<NodeMemoryPlan, rkyv::rancor::Error>(&archive)
        .expect_err("the parts describe no plan");
    assert!(refusal.to_string().contains(expected), "{refusal}");
    let json = json
        .replace("\"by_tenant\":1001", "\"by_region\":1001")
        .replace("\"by_tenant\":1000", "\"by_region\":1000");
    let refusal =
        serde_json::from_str::<NodeMemoryPlan>(&json).expect_err("the parts describe no plan");
    assert!(refusal.to_string().contains(expected), "{refusal}");
}

#[test]
fn json_carries_every_figure_that_follows_from_the_plan() {
    let plan = partitioned(
        nonzero!(2_000u64),
        2,
        Some(request(2)),
        vec![output(per_branch()), keys()],
    );
    let json = serde_json::to_value(&plan).expect("a plan is plain JSON");
    assert_eq!(json["basis"], "Request");
    assert_eq!(json["request"], 2 * MIB);
    assert_eq!(json["planned"]["bytes"], 4_000 * MIB);
    assert_eq!(json["planned"]["at_least"], false);
    assert_eq!(json["maximum"]["bytes"], 2_000 * MIB);
    assert_eq!(json["maximum"]["at_least"], true);
    let run = &json["units"]["Scheduled"]["runs"][0];
    assert_eq!(run["branches"]["by_tenant"], 1_000);
    assert_eq!(run["planned_for_each"]["bytes"], 2_000 * MIB);
    assert_eq!(run["unplaced"], 0);
    assert_eq!(run["servers"]["node-1"]["units"], 2);
    let sender = emitter(
        None,
        PlannedUnits::Scheduled {
            runs: vec![instance(0, 2)],
        },
    );
    let sender = NodeMemoryPlan::new(sender).expect("the plan counts the partitions it names");
    let json = serde_json::to_value(&sender).expect("a plan is plain JSON");
    let run = &json["units"]["Scheduled"]["runs"][0];
    assert_eq!(run["partitions"]["by_tenant"], 2);
    assert_eq!(run["maximum_for_each"]["bytes"], 17 * MIB);
    assert_eq!(
        serde_json::from_value::<NodeMemoryPlan>(json).expect("the plan reads back"),
        sender
    );

    let NodeMemoryPlanParts {
        node,
        request,
        copies,
        holdings,
        units,
    } = plan.into_parts();
    let assessment = assessed(
        NodeMemoryPlan::new(NodeMemoryPlanParts {
            node,
            request,
            copies,
            holdings,
            units,
        })
        .expect("the parts describe the plan they were taken from"),
        BTreeMap::from([
            (server("node-1"), room(1_024 * MIB)),
            (server("node-2"), room(0)),
            (
                server("node-3"),
                PlannedServerRoom::NotRead {
                    reason: "the node is not live".to_string(),
                },
            ),
        ]),
    );
    let json = serde_json::to_value(&assessment).expect("an assessment is plain JSON");
    let servers = &json["servers"];
    assert_eq!(servers["node-1"]["planned"]["bytes"], 4_000 * MIB);
    assert_eq!(servers["node-1"]["short_by"]["bytes"], 2_976 * MIB);
    assert_eq!(servers["node-1"]["room"]["Read"]["bytes"], 1_024 * MIB);
    assert_eq!(servers["node-2"]["planned"]["bytes"], 0);
    assert!(servers["node-2"]["short_by"].is_null());
    assert!(servers["node-3"]["short_by"].is_null());
    assert_eq!(
        serde_json::from_value::<MemoryAssessment>(json).expect("the assessment reads back"),
        assessment
    );

    let warnings = assessment.warnings();
    let json = serde_json::to_value(&warnings).expect("the warnings are plain JSON");
    let short = &json["shortfalls"][0];
    assert_eq!(short["server"], "node-1");
    assert_eq!(short["room"]["bytes"], 1_024 * MIB);
    assert_eq!(short["planned"]["bytes"], 4_000 * MIB);
    assert_eq!(short["short_by"]["bytes"], 2_976 * MIB);
    assert_eq!(short["nodes"][0]["units"], 2);
    assert_eq!(
        serde_json::from_value::<MemoryWarnings>(json).expect("the warnings read back"),
        warnings
    );
}

/// Sums and products are checked against 128-bit arithmetic, which holds every one of them.
#[test]
fn bolero_planned_memory_is_the_exact_sum_until_64_bits_are_full() {
    bolero::check!()
        .with_iterations(4_096)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let first = figure(&mut arbitrary);
            let second = figure(&mut arbitrary);
            let copies = arbitrary.entropy().any_u64();
            let room = arbitrary.entropy().any_u64();

            let sum = u128::from(first.known_bytes()) + u128::from(second.known_bytes());
            assert_figure(
                first.plus(second),
                sum,
                first.is_partial() || second.is_partial(),
            );
            let product = u128::from(first.known_bytes()) * u128::from(copies);
            assert_figure(
                first.times(copies),
                product,
                first.is_partial() && copies > 0,
            );

            match first.beyond(room) {
                Some(short) => {
                    assert_eq!(
                        u128::from(short.known_bytes()) + u128::from(room),
                        u128::from(first.known_bytes())
                    );
                    assert!(short.known_bytes() > 0);
                    assert_eq!(short.is_partial(), first.is_partial());
                }
                None => assert!(first.known_bytes() <= room),
            }
        });
}

fn figure(arbitrary: &mut Arbitrary<'_>) -> PlannedMemory {
    let bytes = arbitrary.entropy().any_u64();
    if arbitrary.entropy().flag() {
        PlannedMemory::AtLeast(bytes)
    } else {
        PlannedMemory::Exactly(bytes)
    }
}

fn assert_figure(figure: PlannedMemory, exact: u128, partial: bool) {
    match u64::try_from(exact) {
        Ok(bytes) => {
            assert_eq!(figure.known_bytes(), bytes);
            assert_eq!(figure.is_partial(), partial);
        }
        Err(_) => assert_eq!(figure, PlannedMemory::AtLeast(u64::MAX)),
    }
}
