#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "test fixture construction remains outside product execution"
    )
)]
//! A small shop's graph and the servers it is placed on, for the tests that plan memory.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};

use nervix_models::{
    ClusterNodeName, CommittedNodeRecord, DomainName, ExternalPartitionSet, MemoryAssessment,
    MemoryRoom, MemoryRoomBound, ModelIndex, ModelKind, ModelName, NodeRef, NodeUnitRef,
    PartitionTopology, PlannedServerRoom, ScheduledDomain, SourcePartitionObservation, Unit,
};

#[cfg(feature = "testing")]
use crate::registry::scheduler::SchedulerMode;
use crate::registry::{
    DomainSchedulingInputs, MemoryPlacement, PlannedChange, ServerMemory,
    domain_state::DomainState,
    graph::ActiveGraph,
    partition_topology::source_specs,
    test_fixtures::{example_graph_models, named},
    uniform_records,
};

pub(in crate::registry) const MIB: u64 = 1 << 20;

/// What every graph of the shop builds on: orders of a tenant, and what reads and sends them.
pub(in crate::registry) const SHOP: &str = "
    CREATE UNPACED DOMAIN shop;
    CREATE SCHEMA orders ( tenant STRING, id I64, amount I64 );
    CREATE SCHEMA tenant_key ( tenant STRING );
    CREATE SCHEMA amount_key ( amount I64 );
    CREATE SCHEMA order_key ( id I64 );
    CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, id integer, amount integer );
    CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
    CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = 'localhost:9092' };
    CREATE VHOST edge shop.example.com;
    CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
";

pub(in crate::registry) fn shop() -> DomainName {
    named("shop")
}

/// The graph `statements` declare on top of [`SHOP`].
pub(in crate::registry) fn shop_graph(statements: &str) -> ActiveGraph {
    let (domain, models) = example_graph_models("the shop", &format!("{SHOP}{statements}"));
    let models = models.into_iter().collect::<ModelIndex>();
    DomainState::build(&domain, &models)
        .unwrap_or_else(|error| panic!("the test graph is valid: {error:#}\n{statements}"))
        .graph
}

pub(in crate::registry) fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, named::<ModelName>(name))
}

/// The one unit of a node that is not divided.
pub(in crate::registry) fn single(kind: ModelKind, name: &str) -> NodeUnitRef {
    NodeUnitRef::new(node(kind, name), Unit::SINGLE)
}

/// The server that runs the one unit of a node.
pub(in crate::registry) fn server_of(
    scheduled: &ScheduledDomain,
    kind: ModelKind,
    name: &str,
) -> String {
    let server = scheduled
        .placement
        .of(&node(kind, name))
        .single_unit()
        .execution_node()
        .unwrap_or_else(|| panic!("{kind:?} {name} has a server"));
    server.as_str().to_string()
}

/// What the readers of `graph` report of topics that have `partitions` partitions each.
pub(in crate::registry) fn reported_topics(
    graph: &ActiveGraph,
    partitions: NonZeroU32,
) -> PartitionTopology {
    let specs = source_specs(&shop(), graph).expect("every reader names its client");
    let mut topology = PartitionTopology::default();
    for spec in specs.values() {
        topology.sources.insert(
            spec.ingestor.clone(),
            SourcePartitionObservation {
                configuration: spec.fingerprint,
                partitions: Some(ExternalPartitionSet::Partitioned(partitions)),
                epoch: 0,
            },
        );
    }
    topology
}

/// The servers of the shop, with the room each reported.
#[derive(Clone)]
pub(in crate::registry) struct ShopServers {
    pub live: Vec<ClusterNodeName>,
    /// The live servers that take new units.
    pub candidates: BTreeSet<ClusterNodeName>,
    pub records: BTreeMap<ClusterNodeName, CommittedNodeRecord>,
    pub rooms: BTreeMap<ClusterNodeName, PlannedServerRoom>,
}

impl ShopServers {
    /// A live server for each of `rooms`, named `node-1` and on, with that many bytes to spare. A
    /// server without a number gave no reading.
    pub fn with_room(rooms: &[Option<u64>]) -> Self {
        let mut live = Vec::new();
        let mut reported = BTreeMap::new();
        for (index, room) in rooms.iter().enumerate() {
            let server = named::<ClusterNodeName>(&format!("node-{}", index + 1));
            let room = match room {
                Some(bytes) => PlannedServerRoom::Read(MemoryRoom {
                    bytes: *bytes,
                    bound: MemoryRoomBound::Data,
                    missing: Vec::new(),
                }),
                None => PlannedServerRoom::NotRead {
                    reason: "it did not answer".to_string(),
                },
            };
            live.push(server.clone());
            reported.insert(server, room);
        }
        Self {
            candidates: live.iter().cloned().collect(),
            records: uniform_records(&live),
            live,
            rooms: reported,
        }
    }

    pub fn memory<'a>(&'a self, base: Option<&'a ScheduledDomain>) -> ServerMemory<'a> {
        ServerMemory {
            rooms: &self.rooms,
            base,
            live_nodes: &self.live,
        }
    }

    /// `graph` placed as the whole of one change to `base`.
    pub fn place(&self, graph: &ActiveGraph, base: Option<&ScheduledDomain>) -> ScheduledDomain {
        self.schedule(graph, 0, base, Some(self.memory(base)))
    }

    /// `graph` scheduled in place of `existing`, as a preview shows it. Without `memory` it is
    /// ranked as if nothing ran.
    pub fn schedule(
        &self,
        graph: &ActiveGraph,
        replica_count: usize,
        existing: Option<&ScheduledDomain>,
        memory: Option<ServerMemory<'_>>,
    ) -> ScheduledDomain {
        self.schedule_observed(
            graph,
            replica_count,
            existing,
            memory.map(|servers| MemoryPlacement {
                servers,
                previewed: true,
            }),
            #[cfg(feature = "testing")]
            SchedulerMode::Sticky,
            &PartitionTopology::default(),
        )
    }

    /// `graph` as the change that `topology`, what its inputs observed, makes to `existing`. No
    /// preview shows such a change.
    pub fn place_observed(
        &self,
        graph: &ActiveGraph,
        existing: Option<&ScheduledDomain>,
        topology: &PartitionTopology,
    ) -> ScheduledDomain {
        self.schedule_observed(
            graph,
            0,
            existing,
            Some(MemoryPlacement {
                servers: self.memory(existing),
                previewed: false,
            }),
            #[cfg(feature = "testing")]
            SchedulerMode::Sticky,
            topology,
        )
    }

    /// As [`Self::schedule`], once the inputs of the graph have reported `topology`.
    pub fn schedule_observed(
        &self,
        graph: &ActiveGraph,
        replica_count: usize,
        existing: Option<&ScheduledDomain>,
        memory: Option<MemoryPlacement<'_>>,
        #[cfg(feature = "testing")] scheduler_mode: SchedulerMode,
        topology: &PartitionTopology,
    ) -> ScheduledDomain {
        let candidates = self.candidates.iter().cloned().collect::<Vec<_>>();
        graph
            .schedule_for_domain_with_topology(
                DomainSchedulingInputs {
                    domain: &shop(),
                    cluster_nodes: &candidates,
                    replica_count,
                    existing,
                    records: &self.records,
                    memory,
                },
                #[cfg(feature = "testing")]
                scheduler_mode,
                topology,
                None,
            )
            .unwrap_or_else(|error| panic!("the test graph can be scheduled: {error:#}"))
    }

    /// What the change from `base` to `scheduled`, which places `graph`, adds to the servers.
    pub fn assess(
        &self,
        graph: &ActiveGraph,
        base: Option<&ScheduledDomain>,
        scheduled: &ScheduledDomain,
    ) -> MemoryAssessment {
        graph
            .assess_memory(
                &shop(),
                PlannedChange {
                    scheduled,
                    memory: self.memory(base),
                    candidates: &self.candidates,
                    records: &self.records,
                },
            )
            .unwrap_or_else(|error| panic!("every size can be read: {error:#}"))
    }
}
