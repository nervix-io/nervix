//! A domain's memory report compared with the view every binding reads it through.
//!
//! Layer: test harness.
//! - **Owns.** Rebuilding what each server holds from the view alone, and comparing every other
//!   figure with the report it came from.
//! - **Depends on.** The production view and the vocabulary's test generators.
//! - **Must not know.** Any host language, or how the report travels.

use std::collections::BTreeMap;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::ClusterNodeName;

use super::{
    command_reports::completed,
    memory_warnings::{assert_room, basis, node, planned},
};
use crate::{
    DomainMemory, GraphNodeHoldings, GraphNodeMemory, LimitedResource, LiveBranches,
    MeasuredMemory, MemoryTotal, Outcome, PhysicalMemory, PhysicalMemoryClass, ServerMemory,
    UncountedReason,
};

fn class(class: PhysicalMemoryClass) -> nervix_models::PhysicalMemoryClass {
    match class {
        PhysicalMemoryClass::Host => nervix_models::PhysicalMemoryClass::Host,
        PhysicalMemoryClass::Gpu => nervix_models::PhysicalMemoryClass::Gpu,
    }
}

fn resource(resource: LimitedResource) -> nervix_models::LimitedResource {
    match resource {
        LimitedResource::WindowState => nervix_models::LimitedResource::WindowState,
        LimitedResource::CarriedState => nervix_models::LimitedResource::CarriedState,
        LimitedResource::GuestMemory => nervix_models::LimitedResource::GuestMemory,
        LimitedResource::GuestTables => nervix_models::LimitedResource::GuestTables,
    }
}

fn measured(shown: MeasuredMemory) -> nervix_models::MeasuredMemory {
    if shown.at_least() {
        nervix_models::MeasuredMemory::AtLeast(shown.bytes())
    } else {
        nervix_models::MeasuredMemory::Exactly(shown.bytes())
    }
}

fn memory(shown: &PhysicalMemory) -> nervix_models::PhysicalMemoryId {
    let memory = match shown.gpu() {
        None => {
            assert_eq!(shown.gpu_instance(), None, "only a GPU has instances");
            nervix_models::PhysicalMemoryId::HostRam
        }
        Some(gpu) => {
            let gpu = nervix_models::GpuUuid::parse(gpu)
                .assured("a view names a GPU by its valid identifier");
            match shown.gpu_instance() {
                None => nervix_models::PhysicalMemoryId::Gpu(gpu),
                Some(instance) => nervix_models::PhysicalMemoryId::GpuInstance { gpu, instance },
            }
        }
    };
    assert_eq!(class(shown.memory_class()), memory.class());
    memory
}

fn assert_totals(
    shown: &[MemoryTotal],
    totals: BTreeMap<nervix_models::PhysicalMemoryClass, nervix_models::MeasuredMemory>,
) {
    assert_eq!(shown.len(), totals.len());
    for (shown, (of_class, held)) in shown.iter().zip(totals) {
        assert_eq!(class(shown.memory_class()), of_class);
        assert_eq!(measured(shown.held()), held);
    }
}

/// The row a view of a graph node's holdings shows.
fn rebuilt_holdings(shown: &GraphNodeHoldings) -> nervix_models::NodeHoldings {
    let mut limited = Vec::new();
    for limit in shown.limits() {
        limited.push(nervix_models::LimitedUse {
            resource: resource(limit.resource()),
            limit_bytes: limit.limit_bytes(),
            copies: limit.copies(),
            used_bytes: limit.used_bytes(),
            fullest_bytes: limit.fullest_bytes(),
        });
    }
    let mut buffers = Vec::new();
    for buffer in shown.buffers() {
        let measurement = match buffer.accounting() {
            "measured" => nervix_models::BufferMeasurement::Measured {
                bytes: buffer.held_bytes().assured("a measurement carries bytes"),
            },
            "unknown" => nervix_models::BufferMeasurement::Unknown,
            "included_in_node" => nervix_models::BufferMeasurement::IncludedInNode,
            "shared_listener" => nervix_models::BufferMeasurement::SharedListener,
            "no_graph_data" => nervix_models::BufferMeasurement::NoData,
            accounting => panic!("unexpected accounting state {accounting}"),
        };
        buffers.push(nervix_models::BufferMemory {
            connector: buffer.connector().to_owned(),
            entity: buffer.entity().to_owned(),
            buffer: buffer.buffer().to_owned(),
            measurement,
            bound: buffer.declared_bound().to_owned(),
            owners: buffer.owners().clone(),
            limits: buffer.limits().to_vec(),
        });
    }
    let holdings = nervix_models::NodeHoldings {
        own_bytes: shown.own_bytes(),
        shared_bytes: shown.shared_bytes(),
        limited,
        buffers,
    };
    assert_eq!(measured(shown.held()), holdings.measured());
    holdings
}

/// What each server holds for the graph nodes, rebuilt from the views of those graph nodes. A
/// server that no graph node names is left out.
fn rebuilt_rows(
    shown: &[GraphNodeMemory],
) -> BTreeMap<ClusterNodeName, Vec<nervix_models::GraphNodeHoldings>> {
    let mut rows: BTreeMap<ClusterNodeName, Vec<nervix_models::GraphNodeHoldings>> =
        BTreeMap::new();
    for graph_node in shown {
        for on_server in graph_node.servers() {
            let server = ClusterNodeName::parse(on_server.server())
                .assured("a view names a server by its valid name");
            let of_server = rows.entry(server).or_default();
            for holdings in on_server.holdings().unwrap_or_default() {
                of_server.push(nervix_models::GraphNodeHoldings {
                    node: node(graph_node.entity_kind(), graph_node.entity()),
                    memory: memory(holdings.memory()),
                    holdings: rebuilt_holdings(holdings),
                });
            }
        }
    }
    for of_server in rows.values_mut() {
        of_server.sort_by(|left, right| {
            let place = |row: &nervix_models::GraphNodeHoldings| (row.node.clone(), row.memory);
            place(left).cmp(&place(right))
        });
    }
    rows
}

fn assert_graph_node(shown: &GraphNodeMemory, memory: &nervix_models::GraphNodeMemory<'_>) {
    assert_eq!(
        &node(shown.entity_kind(), shown.entity()),
        memory.node,
        "a view keeps the order of the graph nodes"
    );
    match (shown.plan(), memory.plan) {
        (Some(shown), Some(plan)) => {
            assert_eq!(
                shown.request_bytes(),
                plan.request().map(|request| request.bytes().get())
            );
            assert_eq!(planned(shown.planned()), plan.planned());
            assert_eq!(basis(shown.basis()), plan.basis());
            assert_eq!(planned(shown.maximum()), plan.maximum());
        }
        (None, None) => {}
        (shown, plan) => panic!("{shown:?} is not the plan {plan:?}"),
    }
    assert_totals(shown.totals(), memory.totals());
    assert_eq!(shown.servers().len(), memory.servers.len());
    for (shown, (server, on_server)) in shown.servers().iter().zip(&memory.servers) {
        assert_eq!(shown.server(), server.as_str());
        assert_eq!(shown.planned().map(planned), on_server.planned);
        assert_eq!(
            shown.holdings().is_none(),
            on_server.held == nervix_models::HeldOnServer::NotKnown,
            "a server without an answer never shows as one that holds nothing"
        );
    }
}

fn assert_server(
    shown: &ServerMemory,
    memory: &nervix_models::ServerDomainMemory,
    rows: Vec<nervix_models::GraphNodeHoldings>,
) {
    match memory {
        nervix_models::ServerDomainMemory::Reported {
            node: reading,
            holdings,
        } => {
            assert_eq!(shown.unavailable(), None);
            let shown = shown.reading().assured("the server answered");
            assert_eq!(shown.held_bytes(), reading.held.total_bytes);
            assert_eq!(shown.data_limit_bytes(), reading.data_limit_bytes.get());
            assert_room(shown.room(), &reading.room());
            let mut memories = Vec::new();
            for held in shown.memories() {
                memories.push(nervix_models::PhysicalHoldings {
                    memory: self::memory(held.memory()),
                    measured: measured(held.held()),
                });
            }
            let rebuilt = nervix_models::DomainHoldings {
                memories,
                nodes: rows,
            };
            assert_eq!(&rebuilt, holdings);
        }
        nervix_models::ServerDomainMemory::Unavailable {
            reason,
            replicas: _,
        } => {
            assert_eq!(shown.unavailable(), Some(reason.as_str()));
            assert_eq!(shown.reading(), None);
            assert!(rows.is_empty(), "nothing is known of the server");
        }
    }
}

fn assert_branches(shown: &LiveBranches, branches: &nervix_models::LiveBranches) {
    let nervix_models::LiveBranches {
        parametrizer,
        max_branches,
        count,
    } = branches;
    assert_eq!(shown.parametrizer(), parametrizer.as_str());
    assert_eq!(shown.max_branches(), max_branches.get());
    let mut uncounted = Vec::new();
    for partitions in shown.uncounted() {
        let server = || {
            let server = partitions.server().assured("the reason is about a server");
            ClusterNodeName::parse(server).assured("a view names a server by its valid name")
        };
        let because = match partitions.reason() {
            UncountedReason::WithoutServer => {
                assert_eq!(partitions.server(), None);
                nervix_models::Uncounted::WithoutServer
            }
            UncountedReason::Unanswered => nervix_models::Uncounted::Unanswered {
                server: server(),
                reason: partitions
                    .detail()
                    .assured("a view says why a server gave no answer")
                    .to_owned(),
            },
            UncountedReason::NotInstalled => {
                assert_eq!(partitions.detail(), None);
                nervix_models::Uncounted::NotInstalled { server: server() }
            }
        };
        uncounted.push(nervix_models::UncountedPartitions {
            because,
            partitions: partitions
                .partitions()
                .try_into()
                .assured("a view leaves out a reason no partition has"),
        });
    }
    let rebuilt = match shown.counted() {
        Some(counted) => nervix_models::LiveBranchCount::Running { counted, uncounted },
        None => {
            assert_eq!(uncounted, [], "a stopped domain runs no branch to count");
            nervix_models::LiveBranchCount::Stopped
        }
    };
    assert_eq!(&rebuilt, count);
}

fn assert_shows(shown: &DomainMemory, memory: &nervix_models::DomainMemory) {
    let nervix_models::DomainMemory {
        plans: _,
        crowded,
        branches,
        servers,
    } = memory;
    assert_totals(shown.totals(), memory.totals());

    let graph_nodes = memory.graph_nodes();
    assert_eq!(shown.graph_nodes().len(), graph_nodes.len());
    for (shown, graph_node) in shown.graph_nodes().iter().zip(&graph_nodes) {
        assert_graph_node(shown, graph_node);
    }

    let mut rows = rebuilt_rows(shown.graph_nodes());
    assert_eq!(shown.servers().len(), servers.len());
    for (shown, (server, on_server)) in shown.servers().iter().zip(servers) {
        assert_eq!(shown.server(), server.as_str());
        assert_server(shown, on_server, rows.remove(server).unwrap_or_default());
    }

    assert_eq!(shown.branches().len(), branches.len());
    for (shown, branches) in shown.branches().iter().zip(branches) {
        assert_branches(shown, branches);
    }
    assert_eq!(shown.crowded().len(), crowded.len());
    for (shown, crowded) in shown.crowded().iter().zip(crowded) {
        assert_eq!(shown.parametrizer(), crowded.parametrizer.as_str());
        assert_eq!(shown.partitions(), u32::from(crowded.partitions.get()));
        assert_eq!(shown.max_branches(), crowded.max_branches.get());
    }
}

#[test]
fn an_outcome_without_domain_memory_shows_none() {
    assert!(Outcome::new(completed()).domain_memory().is_none());
}

#[test]
fn bolero_domain_memory_views_show_the_whole_report() {
    bolero::check!()
        .with_type::<[u8; 1024]>()
        .for_each(|input| {
            let memory = Arbitrary::new(input, Domain::Vocabulary).domain_memory();
            let mut command = completed();
            command.domain_memory = Some(Box::new(memory.clone()));
            let outcome = Outcome::new(command);
            let shown = outcome
                .domain_memory()
                .assured("the outcome carries its report");
            // A view stays whole once its outcome is gone.
            drop(outcome);
            assert_shows(&shown, &memory);
        });
}
