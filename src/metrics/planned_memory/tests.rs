//! Tests of the planned memory one scrape exposes.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use meticulous::ResultExt as _;
use nervix_models::{
    ClusterNodeIncarnation, HeldMemoryReport, HeldPer, HoldingLimit, Measured, MemoryRequest,
    ModelKind, ModelName, NodeMemoryPlanParts, NodeMemoryReading, NodePlacement, NodeRef,
    ParametrizerName, PlannedHolding, PlannedHoldingKind, RelayName, RunningCopies, ScheduledUnit,
    Timestamp, UnitsOnServer, UnlimitedHolding,
};
use nonzero_ext::nonzero;

use super::*;
use crate::metrics::{MeasuredMemorySeries, PhysicalMemorySeries, RuntimeMetrics};

const MIB: u64 = 1_048_576;

fn server(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test servers are accepted literals")
}

fn by_tenant() -> ParametrizerName {
    ParametrizerName::parse("by_tenant").assured("the test parametrizer is an accepted literal")
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    let name = ModelName::parse(name).assured("the test nodes are accepted literals");
    NodeRef::new(kind, name)
}

/// The units `units` of one node, each on the server beside it.
fn placed(units: impl IntoIterator<Item = (Unit, &'static str)>) -> NodePlacement {
    let mut placement = NodePlacement::default();
    for (unit, name) in units {
        let scheduled = ScheduledUnit {
            primary_node: Some(server(name)),
            assigned_nodes: vec![server(name)],
            ownership_transition: None,
            wasm_state_generations: None,
            wasm_state_reset: None,
            wasm_state_recovery: None,
        };
        placement.units.insert(unit, scheduled);
    }
    placement
}

fn run(
    range: PlannedUnitRange,
    branches: Option<u64>,
    servers: &[(&str, NonZeroU64)],
) -> PlannedUnitRun {
    let mut on_servers = BTreeMap::new();
    for (name, units) in servers {
        let units = UnitsOnServer {
            units: *units,
            added: 0,
        };
        on_servers.insert(server(name), units);
    }
    PlannedUnitRun {
        range,
        branches: branches
            .map(|count| (by_tenant(), count))
            .into_iter()
            .collect(),
        partitions: BTreeMap::new(),
        servers: on_servers,
    }
}

/// A deduplicator of `by_tenant` with `PARTITIONS 2 MAX BRANCHES 2000`, one partition on each of
/// two servers. It sends at 512 KiB for each branch and remembers keys that nothing limits.
fn first_seen(request: Option<MemoryRequest>) -> NodeMemoryPlan {
    let per = HeldPer::Branch {
        parametrizer: by_tenant(),
    };
    let relay = RelayName::parse("notices").assured("the test relay is an accepted literal");
    let one_each = [("node-1", nonzero!(1u64)), ("node-2", nonzero!(1u64))];
    NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: node(ModelKind::Deduplicator, "first_seen"),
        request,
        copies: RunningCopies {
            parametrizers: BTreeSet::from([by_tenant()]),
            outside_branches: false,
        },
        holdings: vec![
            PlannedHolding {
                kind: PlannedHoldingKind::RememberedKeys,
                per: per.clone(),
                limit: HoldingLimit::Unlimited {
                    known_bytes: 0,
                    because: UnlimitedHolding::NoLimitToDeclare,
                },
            },
            PlannedHolding {
                kind: PlannedHoldingKind::RouteOutput {
                    relay,
                    buffers: nonzero!(1u64),
                },
                per,
                limit: HoldingLimit::Bytes(MIB / 2),
            },
        ],
        units: PlannedUnits::Scheduled {
            runs: vec![run(
                PlannedUnitRange::Partitions { first: 0, last: 1 },
                Some(1_000),
                &one_each,
            )],
        },
    })
    .assured("the plan counts the branches it names")
}

/// An HTTP endpoint ingestor, whose one unit every server runs although the schedule names one.
fn http_orders() -> NodeMemoryPlan {
    let relay = RelayName::parse("orders").assured("the test relay is an accepted literal");
    NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, "http_orders"),
        request: None,
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings: vec![PlannedHolding {
            kind: PlannedHoldingKind::RouteOutput {
                relay,
                buffers: nonzero!(1u64),
            },
            per: HeldPer::Unit,
            limit: HoldingLimit::Bytes(MIB),
        }],
        units: PlannedUnits::Scheduled {
            runs: vec![run(
                PlannedUnitRange::Single,
                None,
                &[("node-1", nonzero!(1u64)), ("node-2", nonzero!(1u64))],
            )],
        },
    })
    .assured("the plan names no branches")
}

/// An input whose partitions no broker has reported.
fn orders() -> NodeMemoryPlan {
    NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: node(ModelKind::Ingestor, "orders"),
        request: Some(MemoryRequest::new(nonzero!(2_097_152u64))),
        copies: RunningCopies {
            parametrizers: BTreeSet::from([by_tenant()]),
            outside_branches: false,
        },
        holdings: Vec::new(),
        units: PlannedUnits::AwaitingPartitions {
            units: None,
            branches: BTreeMap::from([(by_tenant(), 3_000)]),
        },
    })
    .assured("the plan counts the branches it names")
}

/// An emitter with two instances for the three partitions of its input. An instance collects 1 MiB
/// for each partition it reads and sends at 512 KiB.
fn sender() -> NodeMemoryPlan {
    let relay = RelayName::parse("orders").assured("the test relay is an accepted literal");
    let reads = |instance: u64, partitions: u64, name: &str| PlannedUnitRun {
        partitions: BTreeMap::from([(by_tenant(), partitions)]),
        ..run(
            PlannedUnitRange::Instances {
                first: instance,
                last: instance,
            },
            None,
            &[(name, nonzero!(1u64))],
        )
    };
    NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: node(ModelKind::Emitter, "sender"),
        request: None,
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings: vec![
            PlannedHolding {
                kind: PlannedHoldingKind::CollectedInput { relay },
                per: HeldPer::Partition {
                    parametrizer: by_tenant(),
                },
                limit: HoldingLimit::Bytes(MIB),
            },
            PlannedHolding {
                kind: PlannedHoldingKind::Emission,
                per: HeldPer::Unit,
                limit: HoldingLimit::Bytes(MIB / 2),
            },
        ],
        units: PlannedUnits::Scheduled {
            runs: vec![reads(0, 2, "node-1"), reads(1, 1, "node-2")],
        },
    })
    .assured("the plan counts the partitions it names")
}

/// Every series about planned memory in the text of one scrape of `name`, comments left out.
fn scrape(
    metrics: &RuntimeMetrics,
    name: &str,
    placement: &DomainPlacement,
    plans: &[NodeMemoryPlan],
) -> Vec<String> {
    let node = server(name);
    let domain = DomainName::parse("shop").assured("the test domain is an accepted literal");
    let reading = NodeMemoryReading {
        incarnation: ClusterNodeIncarnation::new(1),
        observed_at: Timestamp::from_unix_nanos(1),
        held: HeldMemoryReport {
            total_bytes: 0,
            lines: Vec::new(),
        },
        data_limit_bytes: nonzero!(1_073_741_824u64),
        available_ram_bytes: Measured::Value(1_073_741_824),
        control_groups: Measured::Value(Vec::new()),
    };
    let physical = PhysicalMemorySeries {
        node: &node,
        physical_memory: &[],
        reading: &reading,
    };
    let measured = MeasuredMemorySeries {
        node: &node,
        held: &reading.held,
        states: &BTreeMap::new(),
        domains: &BTreeMap::new(),
    };
    let planned = PlannedMemorySeries {
        node: &node,
        domains: vec![DomainMemoryPlans {
            domain: &domain,
            placement,
            plans,
        }],
    };
    let mut series = Vec::new();
    for line in metrics
        .prometheus_text_with_memory(&physical, &measured, &planned)
        .lines()
    {
        if line.starts_with("nervix_graph_node_") || line.starts_with("nervix_domain_memory_") {
            series.push(line.to_string());
        }
    }
    series
}

#[test]
fn a_scrape_shows_the_request_the_share_and_both_figures_of_the_units_it_runs() {
    let mut placement = DomainPlacement::default();
    let partitions = [
        (Unit::partition(0), "node-1"),
        (Unit::partition(1), "node-2"),
    ];
    placement.place(
        node(ModelKind::Deduplicator, "first_seen"),
        placed(partitions),
    );
    placement.place(
        node(ModelKind::Ingestor, "http_orders"),
        placed([(Unit::SINGLE, "node-1")]),
    );
    let request = MemoryRequest::new(nonzero!(2_097_152u64));
    let plans = [first_seen(Some(request)), http_orders(), orders()];
    assert_eq!(
        scrape(&RuntimeMetrics::default(), "node-2", &placement, &plans),
        [
            "nervix_domain_memory_planned_bytes{coverage=\"complete\",domain=\"shop\",\
             memory_class=\"host\",physical_node_id=\"node-2\"} 2098200576",
            "nervix_graph_node_maximum_memory_bytes{coverage=\"complete\",domain=\"shop\",\
             instance=\"-\",kind=\"ingestor\",memory_class=\"host\",node=\"http_orders\",\
             partition=\"-\",physical_node_id=\"node-2\"} 1048576",
            "nervix_graph_node_maximum_memory_bytes{coverage=\"partial\",domain=\"shop\",\
             instance=\"-\",kind=\"deduplicator\",memory_class=\"host\",node=\"first_seen\",\
             partition=\"1\",physical_node_id=\"node-2\"} 524288000",
            "nervix_graph_node_memory_request_bytes{domain=\"shop\",kind=\"deduplicator\",\
             memory_class=\"host\",node=\"first_seen\",physical_node_id=\"node-2\"} 2097152",
            "nervix_graph_node_planned_branches{domain=\"shop\",instance=\"-\",kind=\"\
             deduplicator\",node=\"first_seen\",parametrizer=\"by_tenant\",partition=\"1\",\
             physical_node_id=\"node-2\"} 1000",
            "nervix_graph_node_planned_memory_bytes{basis=\"maximum\",coverage=\"complete\",\
             domain=\"shop\",instance=\"-\",kind=\"ingestor\",memory_class=\"host\",node=\"\
             http_orders\",partition=\"-\",physical_node_id=\"node-2\"} 1048576",
            "nervix_graph_node_planned_memory_bytes{basis=\"request\",coverage=\"complete\",\
             domain=\"shop\",instance=\"-\",kind=\"deduplicator\",memory_class=\"host\",node=\"\
             first_seen\",partition=\"1\",physical_node_id=\"node-2\"} 2097152000",
        ]
    );
}

/// A figure has one series, whose coverage says whether anything is missing in it.
#[test]
fn a_figure_without_every_limit_is_partial_and_the_next_scrape_forgets_it() {
    let metrics = RuntimeMetrics::default();
    let mut placement = DomainPlacement::default();
    let partitions = [
        (Unit::partition(0), "node-1"),
        (Unit::partition(1), "node-2"),
    ];
    placement.place(
        node(ModelKind::Deduplicator, "first_seen"),
        placed(partitions),
    );
    let of_domain = |plan: NodeMemoryPlan| {
        let mut series = scrape(&metrics, "node-1", &placement, &[plan]);
        series.retain(|line| line.starts_with("nervix_domain_memory_planned_bytes"));
        series
    };
    assert_eq!(
        of_domain(first_seen(None)),
        [
            "nervix_domain_memory_planned_bytes{coverage=\"partial\",domain=\"shop\",\
             memory_class=\"host\",physical_node_id=\"node-1\"} 524288000"
        ]
    );
    let request = MemoryRequest::new(nonzero!(1_048_576u64));
    assert_eq!(
        of_domain(first_seen(Some(request))),
        [
            "nervix_domain_memory_planned_bytes{coverage=\"complete\",domain=\"shop\",\
             memory_class=\"host\",physical_node_id=\"node-1\"} 1048576000"
        ]
    );
}

#[test]
fn an_instance_counts_the_partitions_it_reads_and_shows_no_branches() {
    let mut placement = DomainPlacement::default();
    let mut instances = Vec::new();
    for (index, name) in [(0, "node-1"), (1, "node-2")] {
        let unit = Unit::try_instance(index).expect("the instance is addressable");
        instances.push((unit, name));
    }
    placement.place(node(ModelKind::Emitter, "sender"), placed(instances));
    for (name, instance, bytes) in [("node-1", 0, 2_621_440), ("node-2", 1, 1_572_864)] {
        let labels = format!(
            "coverage=\"complete\",domain=\"shop\",instance=\"{instance}\",kind=\"emitter\",\
             memory_class=\"host\",node=\"sender\",partition=\"-\",physical_node_id=\"{name}\""
        );
        assert_eq!(
            scrape(&RuntimeMetrics::default(), name, &placement, &[sender()],),
            [
                format!(
                    "nervix_domain_memory_planned_bytes{{coverage=\"complete\",domain=\"shop\",\
                     memory_class=\"host\",physical_node_id=\"{name}\"}} {bytes}"
                ),
                format!("nervix_graph_node_maximum_memory_bytes{{{labels}}} {bytes}"),
                format!(
                    "nervix_graph_node_planned_memory_bytes{{basis=\"maximum\",{labels}}} {bytes}"
                ),
            ]
        );
    }
}

#[test]
fn a_server_that_runs_no_planned_unit_has_no_series() {
    let mut placement = DomainPlacement::default();
    let partitions = [
        (Unit::partition(0), "node-1"),
        (Unit::partition(1), "node-2"),
    ];
    placement.place(
        node(ModelKind::Deduplicator, "first_seen"),
        placed(partitions),
    );
    let plans = [first_seen(None), orders()];
    assert_eq!(
        scrape(&RuntimeMetrics::default(), "node-3", &placement, &plans),
        Vec::<String>::new()
    );
}
