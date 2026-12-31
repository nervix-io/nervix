//! The memory a node's graphs hold, as one scrape of the node exposes it.
//!
//! Layer: infrastructure.
//! - **Owns.** The Prometheus series of measured graph memory: what the node holds in all and by
//!   kind of holder, what each domain and each unit holds, how the running copies use the limits of
//!   their statement, and which buffers of a connector are measured.
//! - **Depends on.** The vocabulary's measured holdings.
//! - **Must not know.** How bytes are counted, which holders share an allocation, or what is
//!   planned for a graph node.
//!
//! The families are built from the one reading a scrape took, and nothing of them is kept: a unit
//! that has left the server, or a coverage that no longer holds, is absent from the next scrape. A
//! scrape shows only what its own server holds, so the figures of several servers add up without
//! counting anything twice.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_approx_into::ApproxInto as _;
use nervix_models::{
    BufferMemory, ClusterNodeName, DomainName, DomainNodeRef, DomainUnitHoldings, HeldMemoryReport,
    MeasuredMemory, ModelKind, NodeHoldings, NodeUnitRef, PhysicalMemoryClass, ResidentStateMemory,
};
use prometheus::{GaugeVec, Registry, proto::MetricFamily};

use super::{
    instance_label, partition_label,
    physical_memory::{Coverage, HOLDS, gauges},
};

impl From<MeasuredMemory> for Coverage {
    /// A figure is partial while something it counts is not measured.
    fn from(measured: MeasuredMemory) -> Self {
        if measured.is_partial() {
            Self::Partial
        } else {
            Self::Complete
        }
    }
}

/// What one scrape exposes of the memory a server's graphs hold.
pub(crate) struct MeasuredMemorySeries<'scrape> {
    pub(crate) node: &'scrape ClusterNodeName,
    /// What the graphs of all domains hold together.
    pub(crate) held: &'scrape HeldMemoryReport,
    /// What the units of each graph node keep as state.
    pub(crate) states: &'scrape BTreeMap<DomainNodeRef, ResidentStateMemory>,
    /// What each domain holds that runs a unit on the server or still holds something there.
    pub(crate) domains: &'scrape BTreeMap<DomainName, DomainUnitHoldings>,
}

impl MeasuredMemorySeries<'_> {
    /// The families of this scrape, built as those of the server's physical memories are.
    pub(crate) fn families(&self) -> Vec<MetricFamily> {
        let scrape = Registry::new();
        self.held_in_all(&scrape);
        self.kept_state(&scrape);
        let domains = DomainFamilies::of(&scrape);
        for (domain, holdings) in self.domains {
            domains.export(self.node, domain, holdings);
        }
        scrape.gather()
    }

    fn held_in_all(&self, scrape: &Registry) {
        let total = gauges(
            scrape,
            "nervix_held_memory_bytes",
            "Bytes this node's graphs hold, in motion and at rest, with every buffer that batches \
             share counted once.",
            &[],
        );
        total
            .with_label_values::<&str>(&[])
            .set(self.held.total_bytes.approx_into());
        let lines = gauges(
            scrape,
            "nervix_held_memory_by_holder_bytes",
            "Bytes the holders of one kind hold on this node now. A batch that two kinds hold \
             counts in both, so the series need not add up to nervix_held_memory_bytes.",
            &["holder"],
        );
        for line in &self.held.lines {
            lines
                .with_label_values(&[line.holder.as_str()])
                .set(line.bytes.approx_into());
        }
    }

    fn kept_state(&self, scrape: &Registry) {
        let labels = ["domain", "kind", "node"];
        let private = gauges(
            scrape,
            "nervix_graph_node_private_state_bytes",
            "Private resident state of a graph node on this server.",
            &labels,
        );
        let shared = gauges(
            scrape,
            "nervix_graph_node_shared_state_input_bytes",
            "Full backing bytes of the distinct Arrow input allocations held as state by a graph \
             node on this server.",
            &labels,
        );
        for (node, state) in self.states {
            let labels = [
                node.domain.as_str(),
                node.kind().as_str(),
                node.identifier().as_str(),
            ];
            private
                .with_label_values(&labels)
                .set(state.private_bytes.approx_into());
            shared
                .with_label_values(&labels)
                .set(state.shared_input_bytes.approx_into());
        }
    }
}

/// The families of one scrape that show each domain on its own.
struct DomainFamilies {
    domain: GaugeVec,
    domain_physical: GaugeVec,
    unit: GaugeVec,
    unit_shared: GaugeVec,
    limit: GaugeVec,
    limit_used: GaugeVec,
    ingestor_buffers: BufferFamilies,
    emitter_buffers: BufferFamilies,
    pool_owners: GaugeVec,
    pool_limit: GaugeVec,
}

impl DomainFamilies {
    fn of(scrape: &Registry) -> Self {
        let of_unit = [
            "domain",
            "kind",
            "node",
            "partition",
            "instance",
            "physical_node_id",
            "memory_class",
        ];
        let [domain, kind, node, partition, instance, server, class] = of_unit;
        Self {
            domain: gauges(
                scrape,
                "nervix_domain_memory_measured_bytes",
                "Bytes a domain holds on this server that Nervix measures, with every buffer that \
                 batches share counted once. The coverage is partial while a connector of the \
                 domain keeps a buffer here that nobody measures.",
                &[domain, server, class, "coverage"],
            ),
            domain_physical: gauges(
                scrape,
                "nervix_domain_physical_memory_measured_bytes",
                "Bytes a domain holds in one physical memory of this server: its RAM, a GPU's own \
                 memory, or the memory of one GPU instance of a divided GPU. A GPU without memory \
                 of its own holds what it uses in the RAM.",
                &[domain, server, class, "memory", "coverage"],
            ),
            unit: gauges(
                scrape,
                "nervix_graph_node_measured_memory_bytes",
                "Bytes one unit of a graph node holds on this server, alone or by reference. A \
                 buffer that several units keep counts in full for each of them and once in \
                 nervix_domain_memory_measured_bytes. The coverage is partial while its connector \
                 keeps a buffer that nobody measures.",
                &[
                    domain, kind, node, partition, instance, server, class, "coverage",
                ],
            ),
            unit_shared: gauges(
                scrape,
                "nervix_graph_node_shared_memory_bytes",
                "The part of nervix_graph_node_measured_memory_bytes that a unit keeps by \
                 reference, so others may keep it too. It stays here when the unit is the last to \
                 keep it.",
                &of_unit,
            ),
            limit: gauges(
                scrape,
                "nervix_graph_node_memory_limit_bytes",
                "The most bytes one running copy of a graph node may take of a resource that its \
                 statement limits. A graph node without such a limit has no sample.",
                &[domain, kind, node, server, class, "resource"],
            ),
            limit_used: gauges(
                scrape,
                "nervix_graph_node_memory_limit_used_bytes",
                "Bytes the fullest running copy of one unit takes of a resource that its \
                 statement limits, to hold against nervix_graph_node_memory_limit_bytes.",
                &[
                    domain, kind, node, partition, instance, server, class, "resource",
                ],
            ),
            ingestor_buffers: BufferFamilies {
                state: gauges(
                    scrape,
                    "nervix_ingestor_buffer_measurement_state",
                    "One for each ingestor buffer's accounting state on this server.",
                    &BufferFamilies::state_labels("ingestor"),
                ),
                bytes: gauges(
                    scrape,
                    "nervix_ingestor_buffer_measured_bytes",
                    "Bytes in one buffer of an ingestor's connector on this server, zero while it \
                     is empty. A buffer that nobody measures has no sample.",
                    &BufferFamilies::bytes_labels("ingestor"),
                ),
                limit: gauges(
                    scrape,
                    "nervix_ingestor_buffer_limit",
                    "A configured bound on an ingestor buffer in its declared unit and scope.",
                    &BufferFamilies::limit_labels("ingestor"),
                ),
                owners: gauges(
                    scrape,
                    "nervix_ingestor_buffer_owners",
                    "Observed owners of an ingestor buffer on this server.",
                    &BufferFamilies::owners_labels("ingestor"),
                ),
            },
            emitter_buffers: BufferFamilies {
                state: gauges(
                    scrape,
                    "nervix_emitter_buffer_measurement_state",
                    "One for each emitter buffer's accounting state on this server.",
                    &BufferFamilies::state_labels("emitter"),
                ),
                bytes: gauges(
                    scrape,
                    "nervix_emitter_buffer_measured_bytes",
                    "Bytes in one buffer of an emitter's connector on this server, zero while it \
                     is empty. A buffer that nobody measures has no sample.",
                    &BufferFamilies::bytes_labels("emitter"),
                ),
                limit: gauges(
                    scrape,
                    "nervix_emitter_buffer_limit",
                    "A configured bound on an emitter buffer in its declared unit and scope.",
                    &BufferFamilies::limit_labels("emitter"),
                ),
                owners: gauges(
                    scrape,
                    "nervix_emitter_buffer_owners",
                    "Observed owners of an emitter buffer on this server.",
                    &BufferFamilies::owners_labels("emitter"),
                ),
            },
            pool_owners: gauges(
                scrape,
                "nervix_connector_pool_owners",
                "Observed connection pools for a named client on this server, counted once.",
                &[domain, server, "client", "connector"],
            ),
            pool_limit: gauges(
                scrape,
                "nervix_connector_pool_limit",
                "Configured connection ceiling for a named client, in its declared scope.",
                &[domain, server, "client", "connector", "unit", "scope"],
            ),
        }
    }

    fn export(&self, server: &ClusterNodeName, domain: &DomainName, held: &DomainUnitHoldings) {
        self.export_domain(server, domain, held);
        self.export_units(server, domain, held);
        self.export_buffers(server, domain, held);
    }

    /// The subtotals of the domain: one for each class of memory, and one for each memory.
    fn export_domain(
        &self,
        server: &ClusterNodeName,
        domain: &DomainName,
        held: &DomainUnitHoldings,
    ) {
        let mut classes = BTreeMap::<PhysicalMemoryClass, MeasuredMemory>::new();
        for in_memory in &held.memories {
            let class = in_memory.memory.class();
            let of_class = classes.entry(class).or_insert(MeasuredMemory::NOTHING);
            *of_class = of_class.plus(in_memory.measured);
            self.domain_physical
                .with_label_values(&[
                    domain.as_str(),
                    server.as_str(),
                    class.as_str(),
                    in_memory.memory.to_string().as_str(),
                    Coverage::from(in_memory.measured).as_ref(),
                ])
                .set(in_memory.measured.known_bytes().approx_into());
        }
        for (class, measured) in classes {
            self.domain
                .with_label_values(&[
                    domain.as_str(),
                    server.as_str(),
                    class.as_str(),
                    Coverage::from(measured).as_ref(),
                ])
                .set(measured.known_bytes().approx_into());
        }
    }

    /// What each unit holds in each class of memory, and how its copies use their limits.
    fn export_units(
        &self,
        server: &ClusterNodeName,
        domain: &DomainName,
        held: &DomainUnitHoldings,
    ) {
        let mut units =
            BTreeMap::<&NodeUnitRef, BTreeMap<PhysicalMemoryClass, NodeHoldings>>::new();
        for row in &held.units {
            units
                .entry(&row.unit)
                .or_default()
                .entry(row.memory.class())
                .or_insert(NodeHoldings::NOTHING)
                .absorb(&row.holdings);
        }
        for (unit, classes) in units {
            let kind = unit.node.kind.as_str();
            let node = unit.node.identifier.as_str();
            let partition = partition_label(unit.unit);
            let instance = instance_label(unit.unit);
            for (class, holdings) in classes {
                let of_unit = [
                    domain.as_str(),
                    kind,
                    node,
                    &partition,
                    &instance,
                    server.as_str(),
                    class.as_str(),
                ];
                let [domain, kind, node, partition, instance, server, class] = of_unit;
                let measured = holdings.measured();
                self.unit
                    .with_label_values(&[
                        domain,
                        kind,
                        node,
                        partition,
                        instance,
                        server,
                        class,
                        Coverage::from(measured).as_ref(),
                    ])
                    .set(measured.known_bytes().approx_into());
                self.unit_shared
                    .with_label_values(&of_unit)
                    .set(holdings.shared_bytes.approx_into());
                for limited in &holdings.limited {
                    let resource = limited.resource.as_str();
                    self.limit
                        .with_label_values(&[domain, kind, node, server, class, resource])
                        .set(limited.limit_bytes.approx_into());
                    self.limit_used
                        .with_label_values(&[
                            domain, kind, node, partition, instance, server, class, resource,
                        ])
                        .set(limited.fullest_bytes.approx_into());
                }
            }
        }
    }

    /// The buffers of each connector, those of all its instances on the server together.
    fn export_buffers(
        &self,
        server: &ClusterNodeName,
        domain: &DomainName,
        held: &DomainUnitHoldings,
    ) {
        let graph = held.by_graph_node();
        let mut pools = BTreeSet::new();
        for row in &graph.nodes {
            let families = match row.node.kind {
                ModelKind::Ingestor => &self.ingestor_buffers,
                ModelKind::Emitter => &self.emitter_buffers,
                // No other graph node has a connector.
                _ => continue,
            };
            for buffer in &row.holdings.buffers {
                families.export(
                    [
                        domain.as_str(),
                        server.as_str(),
                        row.node.identifier.as_str(),
                        &buffer.connector,
                        &buffer.entity,
                        &buffer.buffer,
                        row.memory.class().as_str(),
                    ],
                    buffer,
                );
                if let Some(client) = buffer.owners.client()
                    && pools.insert(client)
                {
                    let [domain, server, client, connector] = [
                        domain.as_str(),
                        server.as_str(),
                        client.as_str(),
                        buffer.connector.as_str(),
                    ];
                    if let Some(count) = buffer.owners.count() {
                        self.pool_owners
                            .with_label_values(&[domain, server, client, connector])
                            .set(count.approx_into());
                    }
                    for limit in &buffer.limits {
                        self.pool_limit
                            .with_label_values(&[
                                domain,
                                server,
                                client,
                                connector,
                                limit.unit.as_ref(),
                                limit.scope.as_ref(),
                            ])
                            .set(limit.amount.approx_into());
                    }
                }
            }
        }
    }
}

/// The families that show the buffers of an ingestor or emitter on this server.
struct BufferFamilies {
    state: GaugeVec,
    bytes: GaugeVec,
    limit: GaugeVec,
    owners: GaugeVec,
}

impl BufferFamilies {
    /// The labels of a measured buffer, where `graph_node` names the ingestor or the emitter.
    const fn bytes_labels(graph_node: &'static str) -> [&'static str; 7] {
        [
            "domain",
            "physical_node_id",
            graph_node,
            "connector",
            "entity",
            "buffer",
            "memory_class",
        ]
    }

    const fn state_labels(graph_node: &'static str) -> [&'static str; 8] {
        let [domain, server, graph_node, connector, entity, buffer, class] =
            Self::bytes_labels(graph_node);
        [
            domain, server, graph_node, connector, entity, buffer, class, "state",
        ]
    }

    const fn owners_labels(graph_node: &'static str) -> [&'static str; 8] {
        let [domain, server, graph_node, connector, entity, buffer, class] =
            Self::bytes_labels(graph_node);
        [
            domain, server, graph_node, connector, entity, buffer, class, "owner",
        ]
    }

    const fn limit_labels(graph_node: &'static str) -> [&'static str; 9] {
        let [domain, server, graph_node, connector, entity, buffer, class] =
            Self::bytes_labels(graph_node);
        [
            domain, server, graph_node, connector, entity, buffer, class, "unit", "scope",
        ]
    }

    fn export(&self, labels: [&str; 7], buffer: &BufferMemory) {
        if let Some(bytes) = buffer.measurement.bytes() {
            self.bytes
                .with_label_values(&labels)
                .set(bytes.approx_into());
        }
        let [domain, server, graph_node, connector, entity, name, class] = labels;
        self.state
            .with_label_values(&[
                domain,
                server,
                graph_node,
                connector,
                entity,
                name,
                class,
                buffer.measurement.state(),
            ])
            .set(HOLDS);
        if buffer.owners.client().is_some() {
            return;
        }
        if let Some(owners) = buffer.owners.count() {
            self.owners
                .with_label_values(&[
                    domain,
                    server,
                    graph_node,
                    connector,
                    entity,
                    name,
                    class,
                    buffer.owners.kind().as_ref(),
                ])
                .set(owners.approx_into());
        }
        for limit in &buffer.limits {
            self.limit
                .with_label_values(&[
                    domain,
                    server,
                    graph_node,
                    connector,
                    entity,
                    name,
                    class,
                    limit.unit.as_ref(),
                    limit.scope.as_ref(),
                ])
                .set(limit.amount.approx_into());
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
