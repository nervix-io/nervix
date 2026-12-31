//! What a domain holds in memory, on one server and in a report over all of them.

mod facts;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use meticulous::ResultExt as _;
use nervix_models::{
    BufferLimit, BufferLimitScope, BufferLimitUnit, BufferMeasurement, BufferMemory, BufferOwner,
    BufferOwners, DomainHoldings, DomainMemory, GraphNodeHoldings, LimitedResource, LimitedUse,
    LiveBranchCount, LiveBranches, MeasuredMemory, NodeHoldings, NodeMemoryPlan, NodeRef,
    PhysicalHoldings, PhysicalMemoryId, ServerDomainMemory, Uncounted, UncountedPartitions,
};

pub use self::facts::domain_memory_facts;
use crate::Arbitrary;

/// The most of anything a generated report lists, few enough to keep its values small.
const LISTED: usize = 3;

/// The figures the largest generated report adds up: for each server its memories and its graph
/// nodes, and for each graph node its own and shared bytes, the copies and bytes of its limited
/// resources and the bytes of its buffers.
const FIGURES: usize = LISTED * (LISTED + LISTED * (2 + LISTED * 2 + LISTED * 2));

impl Arbitrary<'_> {
    /// Bytes or copies a server counted, few enough for all the figures of a report to add up, as
    /// they always do on real servers.
    fn measured_figure(&mut self) -> u64 {
        let figures = u64::try_from(FIGURES).assured("supported targets address at most 64 bits");
        self.entropy.boundary_biased(0..=u64::MAX / figures)
    }

    /// Any measured figure, whether or not something is missing from it.
    pub fn measured_memory(&mut self) -> MeasuredMemory {
        let bytes = self.measured_figure();
        if self.entropy.flag() {
            MeasuredMemory::Exactly(bytes)
        } else {
            MeasuredMemory::AtLeast(bytes)
        }
    }

    /// The RAM of a server, a GPU's memory, or the part of it one GPU instance has.
    pub fn physical_memory_id(&mut self) -> PhysicalMemoryId {
        match self.entropy.byte() % 3 {
            0 => PhysicalMemoryId::HostRam,
            1 => PhysicalMemoryId::Gpu(self.gpu_uuid()),
            _ => PhysicalMemoryId::GpuInstance {
                gpu: self.gpu_uuid(),
                instance: u32::try_from(self.entropy.boundary_biased(0..=u64::from(u32::MAX)))
                    .verified("the range above ends at u32::MAX"),
            },
        }
    }

    /// What one graph node holds in one memory: any counts, limits and buffers, whether or not one
    /// node could have them together.
    pub fn node_holdings(&mut self) -> NodeHoldings {
        let mut limited = BTreeMap::new();
        for _ in 0..self.entropy.count(LISTED) {
            let resource = self.entropy.pick([
                LimitedResource::WindowState,
                LimitedResource::CarriedState,
                LimitedResource::GuestMemory,
                LimitedResource::GuestTables,
            ]);
            let used = LimitedUse {
                resource,
                limit_bytes: self.entropy.any_u64(),
                copies: self.measured_figure(),
                used_bytes: self.measured_figure(),
                fullest_bytes: self.entropy.any_u64(),
            };
            limited.insert(resource, used);
        }
        let mut buffers = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            let count = self.entropy.flag().then(|| self.measured_figure());
            let owners = if self.entropy.flag() {
                BufferOwners::Independent {
                    kind: self.entropy.pick([
                        BufferOwner::Instance,
                        BufferOwner::Operation,
                        BufferOwner::TopicPartitionConsumer,
                        BufferOwner::Consumer,
                        BufferOwner::Connection,
                        BufferOwner::ClientSession,
                        BufferOwner::Listener,
                    ]),
                    count,
                }
            } else {
                BufferOwners::SharedClient {
                    client: self.name(),
                    pools: count,
                }
            };
            let mut limits = Vec::new();
            for _ in 0..self.entropy.count(LISTED) {
                limits.push(BufferLimit {
                    amount: self.entropy.any_u64(),
                    unit: self.entropy.pick([
                        BufferLimitUnit::Bytes,
                        BufferLimitUnit::Kilobytes,
                        BufferLimitUnit::Kibibytes,
                        BufferLimitUnit::Messages,
                        BufferLimitUnit::FlowPermits,
                        BufferLimitUnit::Connections,
                        BufferLimitUnit::Commands,
                        BufferLimitUnit::Rows,
                        BufferLimitUnit::Batches,
                        BufferLimitUnit::Frames,
                        BufferLimitUnit::Headers,
                        BufferLimitUnit::Packets,
                        BufferLimitUnit::Records,
                        BufferLimitUnit::Requests,
                        BufferLimitUnit::Positions,
                        BufferLimitUnit::Reports,
                        BufferLimitUnit::Jobs,
                        BufferLimitUnit::Lists,
                        BufferLimitUnit::Receipts,
                        BufferLimitUnit::Series,
                        BufferLimitUnit::Samples,
                        BufferLimitUnit::Discards,
                    ]),
                    scope: self.entropy.pick([
                        BufferLimitScope::PerOwner,
                        BufferLimitScope::PerFrame,
                        BufferLimitScope::PerRequest,
                        BufferLimitScope::PerConnection,
                        BufferLimitScope::PerMessage,
                        BufferLimitScope::PerPoll,
                        BufferLimitScope::PerResponse,
                        BufferLimitScope::PerStream,
                        BufferLimitScope::PerServer,
                        BufferLimitScope::PerValue,
                        BufferLimitScope::PerPacket,
                        BufferLimitScope::PerListener,
                        BufferLimitScope::FetchThreshold,
                        BufferLimitScope::PerDatabaseServer,
                        BufferLimitScope::PerProducerGrant,
                    ]),
                });
            }
            buffers.push(BufferMemory {
                connector: self.string(),
                entity: self.string(),
                buffer: self.string(),
                measurement: self.buffer_measurement(),
                bound: self.string(),
                owners,
                limits,
            });
        }
        NodeHoldings {
            own_bytes: self.measured_figure(),
            shared_bytes: self.measured_figure(),
            limited: limited.into_values().collect(),
            buffers,
        }
    }

    fn buffer_measurement(&mut self) -> BufferMeasurement {
        match self.entropy.byte() % 5 {
            0 => BufferMeasurement::Measured {
                bytes: self.measured_figure(),
            },
            1 => BufferMeasurement::Unknown,
            2 => BufferMeasurement::IncludedInNode,
            3 => BufferMeasurement::SharedListener,
            _ => BufferMeasurement::NoData,
        }
    }

    /// What one server answers for a domain, in the order it answers, whether or not its figures
    /// agree with one another.
    pub fn domain_holdings(&mut self) -> DomainHoldings {
        self.holdings_beside(&[])
    }

    /// One of `known`, or one `another` makes. The parts of a real report speak of the same servers
    /// and graph nodes, which names drawn apart from one another hardly ever do.
    fn known_or<T: Clone>(&mut self, known: &[T], another: impl FnOnce(&mut Self) -> T) -> T {
        if let Some(options) = NonZeroUsize::new(known.len())
            && self.entropy.flag()
        {
            return known[self.entropy.index(options)].clone();
        }
        another(self)
    }

    /// What one server answers for a domain with a plan for each of the `planned` graph nodes, and
    /// perhaps for others.
    fn holdings_beside(&mut self, planned: &[NodeRef]) -> DomainHoldings {
        let mut measured = BTreeMap::new();
        for _ in 0..self.entropy.count(LISTED) {
            measured.insert(self.physical_memory_id(), self.measured_memory());
        }
        let mut held = BTreeMap::new();
        for _ in 0..self.entropy.count(LISTED) {
            let node = self.known_or(planned, Self::planned_node);
            let memory = self.physical_memory_id();
            held.insert((node, memory), self.node_holdings());
        }
        let mut memories = Vec::with_capacity(measured.len());
        for (memory, measured) in measured {
            memories.push(PhysicalHoldings { memory, measured });
        }
        let mut nodes = Vec::with_capacity(held.len());
        for ((node, memory), holdings) in held {
            nodes.push(GraphNodeHoldings {
                node,
                memory,
                holdings,
            });
        }
        DomainHoldings { memories, nodes }
    }

    /// The graph nodes that a server without an answer keeps a replica of. Some of them are among
    /// the `planned` ones.
    fn replicas_beside(&mut self, planned: &[NodeRef]) -> BTreeSet<NodeRef> {
        let mut replicas = BTreeSet::new();
        for _ in 0..self.entropy.count(LISTED) {
            replicas.insert(self.known_or(planned, Self::planned_node));
        }
        replicas
    }

    /// The report on a domain over up to three servers, some of which gave no answer. Some of the
    /// servers and of the graph nodes they hold something for are those of the plans.
    pub fn domain_memory(&mut self) -> DomainMemory {
        let mut plans: Vec<NodeMemoryPlan> = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            let plan = self.node_memory_plan();
            // A report plans a graph node once.
            if plans.iter().all(|known| known.node() != plan.node()) {
                plans.push(plan);
            }
        }
        let mut planned_nodes = Vec::with_capacity(plans.len());
        let mut planned_servers = BTreeSet::new();
        for plan in &plans {
            planned_nodes.push(plan.node().clone());
            planned_servers.extend(plan.servers().cloned());
        }
        let planned_servers = Vec::from_iter(planned_servers);
        let crowded = self.crowded_parametrizers();
        let mut branches = BTreeMap::new();
        for _ in 0..self.entropy.count(LISTED) {
            let live = LiveBranches {
                parametrizer: self.name(),
                max_branches: self.positive_u64(),
                count: self.live_branch_count(),
            };
            branches.insert(live.parametrizer.clone(), live);
        }
        let mut servers = BTreeMap::new();
        for _ in 0..self.entropy.count(LISTED) {
            let memory = if self.entropy.flag() {
                ServerDomainMemory::Reported {
                    node: self.node_memory_reading(),
                    holdings: self.holdings_beside(&planned_nodes),
                }
            } else {
                ServerDomainMemory::Unavailable {
                    reason: self.string(),
                    replicas: self.replicas_beside(&planned_nodes),
                }
            };
            let server = self.known_or(&planned_servers, Self::cluster_node);
            servers.insert(server, memory);
        }
        DomainMemory {
            plans,
            crowded,
            branches: branches.into_values().collect(),
            servers,
        }
    }

    fn live_branch_count(&mut self) -> LiveBranchCount {
        if self.entropy.byte() % 4 == 0 {
            return LiveBranchCount::Stopped;
        }
        let mut reasons = BTreeMap::new();
        for _ in 0..self.entropy.count(LISTED) {
            let because = match self.entropy.byte() % 3 {
                0 => Uncounted::WithoutServer,
                1 => Uncounted::Unanswered {
                    server: self.cluster_node(),
                    reason: self.string(),
                },
                _ => Uncounted::NotInstalled {
                    server: self.cluster_node(),
                },
            };
            reasons.insert(because, self.positive_u64());
        }
        let mut uncounted = Vec::with_capacity(reasons.len());
        for (because, partitions) in reasons {
            uncounted.push(UncountedPartitions {
                because,
                partitions,
            });
        }
        LiveBranchCount::Running {
            counted: self.entropy.any_u64(),
            uncounted,
        }
    }
}
