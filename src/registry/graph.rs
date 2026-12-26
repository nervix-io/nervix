//! The validated execution graph of one domain.
//!
//! Layer: decisions.
//!
//! - **Owns.** The nodes, edges, and validated HTTP request plans a domain's Models form, the
//!   fingerprints that detect a changed shape, the dataflow description a client renders, and the
//!   drop and cycle checks the graph answers.
//! - **Depends on.** The vocabulary and the dataflow-graph description.
//! - **Must not know.** How a node is placed or executed.
#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use error_stack::Report;
use meticulous::{OptionExt, ResultExt};
use nervix_dataflow_graph::{
    DataflowEdge, DataflowEdgeKind, DataflowGraph, DataflowGraphProjection, DataflowInputSide,
    DataflowMetricRef, DataflowNode, DataflowNodeRole, DataflowParametrization,
    DataflowProcessorKind, DataflowSchemaField,
};
#[cfg(test)]
use nervix_models::NodeSchedule;
use nervix_models::{
    BranchCoverage, ConnectorKind, CorrelationKey, CorrelatorMatchPolicy, CreateSchema, DomainName,
    DomainSchedule, ImpactEdgeKind, ImpactNodeCoverage, IngestorInput, Model, ModelIndex,
    ModelKind, ModelName, NodeRef, ParametrizerName, ParseAsType, RelayName,
    ResolvedParametrization, ScheduledDomain, SchemaField, SchemaFingerprint,
};
use nervix_primitives::sync::Arc;
use petgraph::{
    Direction, algo::is_cyclic_directed, graph::DiGraph, prelude::NodeIndex, visit::EdgeRef,
};
use serde::Serialize;

use crate::registry::{
    domain_state::DomainState,
    error::RegistryError,
    graph_loop::DataHop,
    placement::{PlacementAnalysis, PlacementPlan},
    validation::parametrization::model_parametrization,
};
#[derive(Debug, Clone)]
pub(crate) struct ActiveGraph {
    pub(in crate::registry) graph: DiGraph<ActiveNode, EdgeKind>,
    pub(in crate::registry) indices: HashMap<NodeRef, NodeIndex>,
    pub(in crate::registry) placement: PlacementAnalysis,
    pub(in crate::registry) has_inherited_partitions: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DataflowGraphCounts {
    pub(crate) nodes: usize,
    pub(crate) relays: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct UnattributedImpactEdge {
    pub(crate) source: ImpactNodeCoverage,
    pub(crate) target: ImpactNodeCoverage,
    pub(crate) kind: ImpactEdgeKind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct UnattributedImpactTopology {
    pub(crate) nodes: BTreeSet<ImpactNodeCoverage>,
    pub(crate) edges: BTreeSet<UnattributedImpactEdge>,
}

impl ActiveGraph {
    pub(crate) fn from_scheduled_models(
        scheduled: &ScheduledDomain,
    ) -> Result<Self, Report<RegistryError>> {
        let schedule = &scheduled.schedule;
        let graph = Self::of_committed_models(schedule)?;
        graph
            .resolve_partition_topology(
                &schedule.domain,
                &schedule.partition_topology,
                Some(scheduled),
                None,
            )
            .map(std::borrow::Cow::into_owned)
    }

    /// The graph with the partition topology a captured schedule published: an inherited
    /// parametrizer's entities then have the units the schedule placed, which the local graph,
    /// built before any observation, still awaits.
    pub(crate) fn with_scheduled_partition_topology(
        &self,
        scheduled: &ScheduledDomain,
    ) -> Result<std::borrow::Cow<'_, Self>, Report<RegistryError>> {
        let schedule = &scheduled.schedule;
        self.resolve_partition_topology(
            &schedule.domain,
            &schedule.partition_topology,
            Some(scheduled),
            None,
        )
    }

    /// Reuse the local graph when it represents the exact Models of the captured schedule.
    /// Automatic placement must plan from those Models, including labels, even while the local
    /// registry is still catching up. Leave topology resolution to the placement decision.
    pub(crate) fn with_committed_models(
        self,
        schedule: &DomainSchedule,
    ) -> Result<Self, Report<RegistryError>> {
        if self.has_model_definitions(schedule) {
            return Ok(self);
        }
        Self::of_committed_models(schedule)
    }

    fn has_model_definitions(&self, schedule: &DomainSchedule) -> bool {
        if self.indices.len() != schedule.nodes.len() {
            return false;
        }
        for (node, committed) in &schedule.nodes {
            let Some(index) = self.indices.get(node) else {
                return false;
            };
            if self.graph[*index].config.as_ref() != committed.config.as_ref() {
                return false;
            }
        }
        true
    }

    /// The graph the committed Models of `schedule` validate into, built from them.
    pub(crate) fn of_committed_models(
        schedule: &DomainSchedule,
    ) -> Result<Self, Report<RegistryError>> {
        Ok(DomainState::build(&schedule.domain, &schedule.models())?.graph)
    }

    pub(in crate::registry) fn placement_plan(&self) -> PlacementPlan {
        self.placement.plan(self)
    }

    /// The parametrizers at least one of whose entities keeps durable state per key: a
    /// deduplicator, window or WASM processor or an inferencer that declares state under it, or a
    /// materialized relay it parametrizes. Only such a parametrizer has keys to move between units
    /// when its partition count changes. A correlator is none of them: a count change waits until
    /// it holds no record.
    pub(in crate::registry) fn parametrizers_with_keyed_state(
        &self,
    ) -> std::collections::BTreeSet<ParametrizerName> {
        let mut parametrizers = std::collections::BTreeSet::new();
        for node in self.graph.node_weights() {
            if !node.config.keeps_state_per_key() {
                continue;
            }
            if let Some(parametrizer) = node.partition_parametrizer() {
                parametrizers.insert(parametrizer.clone());
            }
        }
        parametrizers
    }

    /// Resolve observation-dependent units before placement; direct graphs keep their existing
    /// graph and allocation path. Installed intake units remain until a replacement can be placed.
    pub(in crate::registry) fn resolve_partition_topology<'a>(
        &'a self,
        domain: &DomainName,
        topology: &nervix_models::PartitionTopology,
        existing: Option<&ScheduledDomain>,
        restored: Option<&nervix_models::PartitionTopologySnapshot>,
    ) -> Result<std::borrow::Cow<'a, Self>, Report<RegistryError>> {
        if !self.has_inherited_partitions {
            return Ok(std::borrow::Cow::Borrowed(self));
        }
        let mut resolved = self.clone();
        for node in resolved.graph.node_weights_mut() {
            let identity = node.node_ref();
            if let Some(parametrization) = &node.resolved_parametrization
                && let Some(parametrizer) = parametrization.parametrizer()
            {
                if let Some(layout) = topology.parametrizers.get(parametrizer) {
                    node.resolved_parametrization =
                        Some(parametrization.clone().with_partitions(layout.partitions()));
                } else if parametrization.is_awaiting_topology()
                    && let Some(epoch) =
                        restored.and_then(|snapshot| snapshot.epochs.get(parametrizer))
                {
                    node.resolved_parametrization =
                        Some(parametrization.clone().with_partitions(epoch.partitions));
                } else if parametrization.is_awaiting_topology()
                    && let Some(existing) = existing
                    && let Some(previous) = existing.schedule.nodes.get(&identity)
                    && let Some(previous) = &previous.resolved_parametrization
                    && previous.same_key_as(parametrization)
                    && let Some(partitions) = previous.partitions()
                {
                    // Discovery suspends new intake while the installed key state keeps its exact
                    // previous execution layout. No inherited count is invented for it.
                    node.resolved_parametrization =
                        Some(parametrization.clone().with_partitions(partitions));
                }
            }
            if let (Some(units), Model::Ingestor(ingestor)) =
                (&mut node.ingestor_units, node.config.as_ref())
            {
                units.resolve_topology(
                    domain,
                    &ingestor.name,
                    topology,
                    existing.and_then(|existing| existing.node(&identity)),
                    restored
                        .and_then(|snapshot| snapshot.intake_units.get(&ingestor.name))
                        .copied(),
                )?;
            }
            if let Some(units) = &mut node.emitter_units {
                units.resolve_topology(topology);
            }
        }
        resolved
            .placement
            .refresh_units(domain, &resolved.indices, &resolved.graph)?;
        Ok(std::borrow::Cow::Owned(resolved))
    }

    /// The current operational layout of every declaration that has a resolved count.
    pub(in crate::registry) fn parametrizer_partitions(
        &self,
        topology: &nervix_models::PartitionTopology,
        existing: Option<&DomainSchedule>,
    ) -> std::collections::BTreeMap<ParametrizerName, nervix_models::ResolvedParametrizerPartitions>
    {
        let mut partitions = std::collections::BTreeMap::new();
        for node in self.graph.node_weights() {
            let Model::Parametrizer(declaration) = node.config.as_ref() else {
                continue;
            };
            let layout = if let Some(layout) = declaration.partitions.direct_layout() {
                Some(layout)
            } else if let Some(layout) = topology.parametrizers.get(&declaration.name) {
                Some(layout.partitions())
            } else if let Some(existing) = existing
                && let Some(prior) = existing.nodes.get(&node.node_ref())
                && let Model::Parametrizer(parametrizer) = prior.config.as_ref()
            {
                parametrizer.partitions.direct_layout()
            } else {
                None
            };
            if let Some(layout) = layout {
                partitions.insert(declaration.name.clone(), layout);
            }
        }
        for node in self.graph.node_weights() {
            if let Some(parametrization) = &node.resolved_parametrization
                && let (Some(parametrizer), Some(layout)) =
                    (parametrization.parametrizer(), parametrization.partitions())
            {
                partitions.entry(parametrizer.clone()).or_insert(layout);
            }
        }
        partitions
    }

    pub(crate) fn node(&self, kind: ModelKind, identifier: &ModelName) -> Option<&ActiveNode> {
        self.indices
            .get(&NodeRef::new(kind, identifier.clone()))
            .and_then(|index| self.graph.node_weight(*index))
    }

    pub(in crate::registry) fn node_count(&self) -> usize {
        self.graph.node_count()
    }

    pub(in crate::registry) fn edge_count(&self) -> usize {
        self.graph.edge_count()
    }

    pub(crate) fn dataflow_graph_counts(&self) -> DataflowGraphCounts {
        let mut nodes = HashSet::<String>::default();
        let mut relays = HashSet::<String>::default();
        for node in self
            .graph
            .node_weights()
            .filter(|node| node.is_dataflow_node())
        {
            if let ModelKind::Relay = node.kind {
                relays.insert(node.dataflow_id());
            } else {
                nodes.insert(node.dataflow_id());
            }
            if let Some(client) = node.dataflow_ingestor_client_node() {
                nodes.insert(client.id);
            }
            if let Some(client) = node.dataflow_emitter_client_node() {
                nodes.insert(client.id);
            }
        }
        DataflowGraphCounts {
            nodes: nodes.len(),
            relays: relays.len(),
        }
    }

    pub(crate) fn edges(&self) -> Vec<ActiveEdge> {
        self.graph
            .edge_references()
            .map(|edge| {
                let from = self
                    .graph
                    .node_weight(edge.source())
                    .verified("this endpoint comes from an edge of the same graph")
                    .identifier
                    .clone();
                let to = self
                    .graph
                    .node_weight(edge.target())
                    .verified("this endpoint comes from an edge of the same graph")
                    .identifier
                    .clone();
                ActiveEdge {
                    from,
                    to,
                    kind: *edge.weight(),
                }
            })
            .collect()
    }

    pub(crate) fn nodes(&self) -> Vec<ActiveNode> {
        self.graph.node_weights().cloned().collect()
    }

    pub(crate) fn node_impact(&self, seed: &NodeRef) -> UnattributedImpactTopology {
        let indices = self
            .indices
            .get(seed)
            .copied()
            .into_iter()
            .collect::<HashSet<_>>();
        self.impact_for_indices(&indices)
    }

    pub(crate) fn downstream_impact(&self, seed: &NodeRef) -> UnattributedImpactTopology {
        let mut pending = self
            .indices
            .get(seed)
            .copied()
            .into_iter()
            .collect::<Vec<_>>();
        let mut selected = HashSet::default();
        while let Some(index) = pending.pop() {
            if !selected.insert(index) {
                continue;
            }
            pending.extend(
                self.graph
                    .edges_directed(index, Direction::Outgoing)
                    .filter_map(|edge| {
                        edge.weight()
                            .propagates_impact_downstream()
                            .then_some(edge.target())
                    }),
            );
        }
        self.impact_for_indices(&selected)
    }

    pub(crate) fn whole_impact(&self) -> UnattributedImpactTopology {
        let indices = self.graph.node_indices().collect::<HashSet<_>>();
        self.impact_for_indices(&indices)
    }

    pub(crate) fn with_configuration_dependencies(
        &self,
        topology: &UnattributedImpactTopology,
    ) -> UnattributedImpactTopology {
        let mut pending = topology
            .nodes
            .iter()
            .filter_map(|coverage| self.indices.get(&coverage.node).copied())
            .collect::<Vec<_>>();
        let mut selected = HashSet::default();
        while let Some(index) = pending.pop() {
            if !selected.insert(index) {
                continue;
            }
            pending.extend(
                self.graph
                    .edges_directed(index, Direction::Incoming)
                    .filter_map(|edge| {
                        edge.weight()
                            .is_configuration_dependency()
                            .then_some(edge.source())
                    }),
            );
        }
        self.impact_for_indices(&selected)
    }

    fn impact_for_indices(&self, indices: &HashSet<NodeIndex>) -> UnattributedImpactTopology {
        let nodes = indices
            .iter()
            .map(|index| {
                self.graph
                    .node_weight(*index)
                    .verified("this index belongs to the graph being projected")
                    .impact_coverage()
            })
            .collect::<BTreeSet<_>>();
        let edges = self
            .graph
            .edge_references()
            .filter(|edge| indices.contains(&edge.source()) && indices.contains(&edge.target()))
            .map(|edge| {
                let source = self
                    .graph
                    .node_weight(edge.source())
                    .verified("this endpoint belongs to the graph being projected")
                    .impact_coverage();
                let target = self
                    .graph
                    .node_weight(edge.target())
                    .verified("this endpoint belongs to the graph being projected")
                    .impact_coverage();
                UnattributedImpactEdge {
                    source,
                    target,
                    kind: edge.weight().impact_kind(),
                }
            })
            .collect::<BTreeSet<_>>();
        UnattributedImpactTopology { nodes, edges }
    }

    /// The fingerprint of every schema model the node at `index` depends on through its
    /// configuration, together with the definition that gives processor state its meaning.
    /// The runtime keys the node's schema-bound state by this identity.
    /// Non-security BLAKE3: identifies admitted schema/configuration state; validation is separate.
    pub(in crate::registry) fn schema_fingerprint_for_index(
        &self,
        index: NodeIndex,
    ) -> SchemaFingerprint {
        /// One schema model that a node's fingerprint covers, encoded so the hash reflects the
        /// exact stored shape rather than the order the graph walk reached it in.
        struct FingerprintedSchema {
            kind: ModelKind,
            identifier: ModelName,
            encoded: Vec<u8>,
        }

        /// What gives a correlator's waiting records their meaning: the side each of them waits
        /// on, the key it waits under, how it is chosen, and the materialized relays whose values
        /// it observed when it arrived. The maximum time and the timeout actions apply to a record
        /// whenever its time is up, so a saved record keeps its meaning under others.
        #[derive(Serialize)]
        struct WaitingRecords<'a> {
            left: &'a [RelayName],
            right: &'a [RelayName],
            key: &'a CorrelationKey,
            match_policy: CorrelatorMatchPolicy,
            observed: Vec<&'a RelayName>,
        }

        let model = self
            .graph
            .node_weight(index)
            .map(|node| node.config.as_ref());
        let processor_state = match model {
            Some(Model::WindowProcessor(window)) => Some((
                b"nervix/window-state/model".as_slice(),
                serde_json::to_vec(&window.state_definition())
                    .assured("registry window models are plain serde structures with string keys"),
            )),
            Some(Model::Deduplicator(deduplicator)) => Some((
                b"nervix/deduplicator-state/key".as_slice(),
                serde_json::to_vec(&deduplicator.deduplicate_on)
                    .assured("processor keys are plain serde structures with string keys"),
            )),
            Some(Model::Correlator(correlator)) => {
                let records = WaitingRecords {
                    left: &correlator.left.from,
                    right: &correlator.right.from,
                    key: &correlator.correlate_by,
                    match_policy: correlator.match_policy,
                    observed: correlator
                        .materialized_state
                        .iter()
                        .map(|dependency| &dependency.relay)
                        .collect(),
                };
                Some((
                    b"nervix/correlator-state/records".as_slice(),
                    serde_json::to_vec(&records)
                        .assured("correlator keys are plain serde structures with string keys"),
                ))
            }
            Some(Model::Reorderer(reorderer)) => Some((
                b"nervix/reorderer-state/order".as_slice(),
                serde_json::to_vec(&reorderer.order_by)
                    .assured("processor keys are plain serde structures with string keys"),
            )),
            _ => None,
        };
        let mut pending = vec![index];
        let mut visited = HashSet::default();
        let mut schemas = Vec::<FingerprintedSchema>::new();

        while let Some(index) = pending.pop() {
            if !visited.insert(index) {
                continue;
            }
            let node = self
                .graph
                .node_weight(index)
                .verified("this index came from the same graph, which is not modified here");
            if let Model::Schema(_)
            | Model::WireJsonSchema(_)
            | Model::WireCborSchema(_)
            | Model::WireAvroSchema(_) = node.config.as_ref()
            {
                schemas.push(FingerprintedSchema {
                    kind: node.kind,
                    identifier: node.identifier.clone(),
                    encoded: serde_json::to_vec(node.config.execution_configuration().as_ref())
                        .assured(
                            "registry models are plain serde structures with string keys, which \
                             serde_json always encodes",
                        ),
                });
            }
            pending.extend(
                self.graph
                    .edges_directed(index, Direction::Incoming)
                    .filter_map(|edge| {
                        edge.weight()
                            .is_configuration_dependency()
                            .then_some(edge.source())
                    }),
            );
        }
        schemas.sort_by(|left, right| {
            left.kind
                .as_str()
                .cmp(right.kind.as_str())
                .then_with(|| left.identifier.as_str().cmp(right.identifier.as_str()))
        });

        let mut hasher = blake3::Hasher::new();
        for schema in schemas {
            hasher.update(schema.kind.as_str().as_bytes());
            hasher.update(&[0]);
            hasher.update(schema.identifier.as_str().as_bytes());
            hasher.update(&[0]);
            hasher.update(&schema.encoded);
            hasher.update(&[0]);
        }
        if let Some((kind, encoded)) = processor_state {
            hasher.update(kind);
            hasher.update(&encoded);
        }
        SchemaFingerprint::from_digest(*hasher.finalize().as_bytes())
    }

    /// Every node of this graph as an unplaced schedule entry, carrying the parametrization and the
    /// schema fingerprint the registry resolved for it, before a scheduler decides where it runs.
    #[cfg(test)]
    pub(crate) fn unplaced_schedule_nodes(&self) -> Vec<NodeSchedule> {
        let mut nodes = Vec::with_capacity(self.graph.node_count());
        for index in self.graph.node_indices() {
            let node = self
                .graph
                .node_weight(index)
                .verified("this index came from the same graph, which is not modified here");
            let mut scheduled = NodeSchedule::new(
                (*node.config).clone(),
                self.schema_fingerprint_for_index(index),
            )
            .with_resolved_parametrization(node.resolved_parametrization.clone());
            if let Some(instancing) = &node.ingestor_units {
                scheduled =
                    scheduled.with_units(&instancing.unit_layout().units().collect::<Vec<_>>());
            }
            if let Some(instancing) = &node.emitter_units {
                scheduled =
                    scheduled.with_units(&instancing.unit_layout().units().collect::<Vec<_>>());
            }
            nodes.push(scheduled);
        }
        nodes
    }

    pub(in crate::registry) fn describe(&self) -> String {
        self.dataflow_projection().render_ascii()
    }

    /// The graph the console draws: every dataflow node, the record flow between them, the
    /// external clients at either end, and the materialized state they read.
    pub(crate) fn to_dataflow_graph(&self, domain: impl Into<String>) -> DataflowGraph {
        self.dataflow_projection().into_graph(domain)
    }

    fn dataflow_projection(&self) -> DataflowGraphProjection {
        let mut schemas = HashMap::default();
        for index in self.graph.node_indices() {
            let node = self
                .graph
                .node_weight(index)
                .verified("this index came from the same graph, which is not modified here");
            let Model::Schema(schema) = node.config.as_ref() else {
                continue;
            };
            schemas.insert(node.identifier.clone(), schema.clone());
        }

        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        // Every dataflow node is walked, whether or not an edge reaches it, so a node nothing
        // sends to or reads from is still drawn. A flow target is itself a dataflow node and so
        // is walked in its own turn, which is why the traversal below never has to remember one.
        for source_index in self.graph.node_indices() {
            let source = self
                .graph
                .node_weight(source_index)
                .verified("this index came from the same graph, which is not modified here");
            if !source.is_dataflow_node() {
                continue;
            }
            nodes.push(source.to_dataflow_node(&schemas));

            for visible_target in visible_dataflow_targets(&self.graph, source_index) {
                let target = self
                    .graph
                    .node_weight(visible_target.index)
                    .verified("this index came from the same graph, which is not modified here");
                let flow_edge =
                    source.dataflow_edge_to(target, dataflow_edge_kind(visible_target.edge_kind));
                edges.push(flow_edge);
            }

            if let Some(client) = source.dataflow_ingestor_client() {
                let ingest_edge = DataflowEdge::data(
                    client.node.id.clone(),
                    source.dataflow_id(),
                    DataflowEdgeKind::Data,
                )
                .with_metric(client.metric);
                edges.push(ingest_edge);
                nodes.push(client.node);
            }
            if let Some(client) = source.dataflow_emitter_client() {
                let emit_edge = DataflowEdge::data(
                    source.dataflow_id(),
                    client.node.id.clone(),
                    DataflowEdgeKind::Data,
                )
                .with_metric(client.metric);
                edges.push(emit_edge);
                nodes.push(client.node);
            }

            edges.extend(source.dataflow_state_link_edges());
        }

        // One drawn node and one drawn edge per identity. A client several nodes name is drawn
        // once, and a generator's source relay, which arrives both as converted record flow and
        // as a state-link declaration, keeps a single state link.
        nodes.sort_by(|left, right| left.id.cmp(&right.id));
        nodes.dedup_by(|left, right| left.id == right.id);
        edges.sort_by(|left, right| {
            left.source
                .cmp(&right.source)
                .then_with(|| left.target.cmp(&right.target))
                .then_with(|| left.kind.cmp(&right.kind))
        });
        edges.dedup_by(|left, right| {
            left.source == right.source && left.target == right.target && left.kind == right.kind
        });

        DataflowGraphProjection {
            statistics: Default::default(),
            nodes,
            edges,
        }
    }
}

/// One node reached by following visible edges, named by the edge kind that leads to it. A node
/// the console does not draw is walked through rather than drawn, so what arrives at the far side
/// keeps the kind the first visible edge carried.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct VisibleDataflowTarget {
    index: NodeIndex,
    edge_kind: EdgeKind,
}

/// The drawn nodes `source_index` reaches, walking through everything the console does not draw.
/// Every returned index is a dataflow node, so a caller already visiting every dataflow node
/// learns of no further node here.
fn visible_dataflow_targets(
    graph: &DiGraph<ActiveNode, EdgeKind>,
    source_index: NodeIndex,
) -> Vec<VisibleDataflowTarget> {
    let mut pending = Vec::new();
    for edge in graph.edges_directed(source_index, Direction::Outgoing) {
        let edge_kind = *edge.weight();
        if edge_kind.is_visible_dataflow_edge() {
            pending.push(VisibleDataflowTarget {
                index: edge.target(),
                edge_kind,
            });
        }
    }

    let mut targets = Vec::new();
    let mut visited = HashSet::new();
    while let Some(step) = pending.pop() {
        if !visited.insert(step) {
            continue;
        }
        let node = graph
            .node_weight(step.index)
            .verified("this index came from the same graph, which is not modified here");
        if node.is_dataflow_node() {
            targets.push(step);
            continue;
        }
        for edge in graph.edges_directed(step.index, Direction::Outgoing) {
            if edge.weight().is_visible_dataflow_edge() {
                pending.push(VisibleDataflowTarget {
                    index: edge.target(),
                    edge_kind: step.edge_kind,
                });
            }
        }
    }

    targets
}

const fn dataflow_edge_kind(kind: EdgeKind) -> DataflowEdgeKind {
    match kind {
        EdgeKind::RequiredBy => DataflowEdgeKind::Data,
        EdgeKind::SendsTo => DataflowEdgeKind::Data,
        EdgeKind::CorrelationTimeout => DataflowEdgeKind::CorrelationTimeout,
        EdgeKind::MessageError => DataflowEdgeKind::MessageError,
        EdgeKind::MaterializedState => DataflowEdgeKind::StateLink,
    }
}

/// One edge of an active graph, named by the models it joins and what the dependency means.
#[derive(Debug, Clone)]
pub(crate) struct ActiveEdge {
    pub(crate) from: ModelName,
    pub(crate) to: ModelName,
    pub(crate) kind: EdgeKind,
}

/// An external system drawn beside the node that talks to it: the client's own drawn node,
/// together with the metric counting what crosses that boundary.
struct DataflowClient {
    node: DataflowNode,
    metric: DataflowMetricRef,
}

#[derive(Debug, Clone)]
pub(crate) struct ActiveNode {
    pub(crate) identifier: ModelName,
    pub(crate) kind: ModelKind,
    pub(crate) config: Arc<Model>,
    pub(crate) resolved_parametrization: Option<ResolvedParametrization>,
    pub(in crate::registry) ingestor_units: Option<super::ingestor_units::IngestorUnits>,
    pub(in crate::registry) emitter_units: Option<super::emitter_units::EmitterUnits>,
    /// The units the node's declarations give it under every count they allow, which its hop
    /// classes follow. Resolving an observed topology leaves it unchanged.
    pub(in crate::registry) declared_units: super::unit_placement::DeclaredUnits,
}

impl ActiveNode {
    /// The units this node is scheduled as, none for a node nothing schedules.
    pub(in crate::registry) fn placement_units(&self) -> Vec<nervix_models::Unit> {
        if !self.kind.is_schedulable() {
            return Vec::new();
        }
        super::unit_placement::UnitLayout::of(self)
            .units()
            .collect()
    }

    /// The parametrizer whose partition count divides this node into units: none for a node whose
    /// kind a parametrizer's partitions do not divide, or that is unparametrized.
    pub(in crate::registry) fn partition_parametrizer(&self) -> Option<&ParametrizerName> {
        if let Model::Parametrizer(parametrizer) = self.config.as_ref() {
            return Some(&parametrizer.name);
        }
        if !super::unit_placement::UnitLayout::divides_by_partitions(self.kind) {
            return None;
        }
        self.resolved_parametrization.as_ref()?.parametrizer()
    }

    /// How this node is addressed: the kind it is and the name it carries, together.
    pub(in crate::registry) fn node_ref(&self) -> NodeRef {
        NodeRef::new(self.kind, self.identifier.clone())
    }

    pub(in crate::registry) fn impact_coverage(&self) -> ImpactNodeCoverage {
        let node = self.node_ref();
        if !is_schedulable_model(self.config.as_ref()) {
            return ImpactNodeCoverage::configuration(node);
        }

        let declared_parametrizer = match self.config.as_ref() {
            Model::Parametrizer(parametrizer) => Some(&parametrizer.name),
            Model::Relay(relay) => relay.parametrization.parametrizer(),
            model => {
                model_parametrization(model).and_then(|selection| selection.parametrizer_ref())
            }
        };
        let branches = match declared_parametrizer {
            Some(parametrizer) => BranchCoverage::AllOfParametrizer {
                parametrizer: parametrizer.clone(),
            },
            None if self.resolved_parametrization.is_some()
                && matches!(self.kind, ModelKind::Emitter | ModelKind::Reingestor) =>
            {
                BranchCoverage::All
            }
            None => BranchCoverage::Unparametrized,
        };
        ImpactNodeCoverage::execution(node, branches)
    }

    fn dataflow_id(&self) -> String {
        format!("{}:{}", self.kind.as_str(), self.identifier.as_str())
    }

    /// The identity of an external node drawn beside an ingestor or an emitter: what names the
    /// node, the `side` that reaches it, and its name. A client a domain configures is named by the
    /// kind of its model, and the applications a client ingestor serves by their connector, both
    /// as the vocabulary spells them.
    fn dataflow_client_id(owner: impl std::fmt::Display, side: ModelKind, name: &str) -> String {
        format!("{owner}_{side}:{name}", side = side.as_str())
    }

    /// The external system node an ingestor reads from. Graph counts use the node alone so they do
    /// not allocate metric strings that only a rendered edge needs.
    fn dataflow_ingestor_client_node(&self) -> Option<DataflowNode> {
        let Model::Ingestor(ingestor) = self.config.as_ref() else {
            return None;
        };
        let transport = ingestor.input.source_phrase().to_string();
        match &ingestor.input {
            IngestorInput::Transport(input) => {
                let source = input.source.source_ref();
                let entity_kind = input.source.entity_kind().as_str();
                Some(DataflowNode::new(
                    Self::dataflow_client_id(entity_kind, ModelKind::Ingestor, source.as_str()),
                    source.as_str(),
                    DataflowNodeRole::Client { transport },
                ))
            }
            // Application producers have no configured identity of their own; they submit
            // through the ingestor, so the node is named by it.
            IngestorInput::Client(_) => Some(DataflowNode::new(
                Self::dataflow_client_id(
                    ConnectorKind::Client,
                    ModelKind::Ingestor,
                    ingestor.name.as_str(),
                ),
                "applications",
                DataflowNodeRole::Client { transport },
            )),
        }
    }

    /// The external system an ingestor reads from. The ingest and emit sides of one named client
    /// are separate identities, so a client both ingested from and emitted to is drawn twice.
    fn dataflow_ingestor_client(&self) -> Option<DataflowClient> {
        let node = self.dataflow_ingestor_client_node()?;
        let metric = DataflowMetricRef::new(
            self.kind.as_str().to_ascii_uppercase(),
            self.identifier.as_str(),
            "received",
            None::<String>,
        );
        Some(DataflowClient { node, metric })
    }

    /// The external system node an emitter writes to. Graph counts use the node alone so they do
    /// not allocate metric strings that only a rendered edge needs.
    fn dataflow_emitter_client_node(&self) -> Option<DataflowNode> {
        let Model::Emitter(emitter) = self.config.as_ref() else {
            return None;
        };
        let client = emitter.connector.client()?;
        Some(DataflowNode::new(
            Self::dataflow_client_id(
                ModelKind::Client.as_str(),
                ModelKind::Emitter,
                client.as_str(),
            ),
            client.as_str(),
            DataflowNodeRole::Client {
                transport: emitter.connector.kind().phrase().to_string(),
            },
        ))
    }

    /// The external system an emitter writes to. The metric names the input relay only when the
    /// emitter has exactly one, since that is what makes the count attributable to a relay.
    fn dataflow_emitter_client(&self) -> Option<DataflowClient> {
        let node = self.dataflow_emitter_client_node()?;
        let Model::Emitter(emitter) = self.config.as_ref() else {
            return None;
        };
        let sole_input_relay = if emitter.from.relays().len() == 1 {
            emitter.from.first().map(|relay| relay.as_str().to_string())
        } else {
            None
        };
        let metric = DataflowMetricRef::new(
            self.kind.as_str().to_ascii_uppercase(),
            self.identifier.as_str(),
            "sent",
            sole_input_relay,
        );
        Some(DataflowClient { node, metric })
    }

    /// The drawn edge from this node to `target`. A generator reads its source relay as
    /// materialized state rather than receiving its records, so that one edge becomes a state
    /// link instead of record flow.
    fn dataflow_edge_to(&self, target: &Self, kind: DataflowEdgeKind) -> DataflowEdge {
        if kind == DataflowEdgeKind::Data && self.is_generator_source_of(target) {
            return DataflowEdge::data(
                self.dataflow_id(),
                target.dataflow_id(),
                DataflowEdgeKind::StateLink,
            );
        }
        DataflowEdge::data(self.dataflow_id(), target.dataflow_id(), kind)
            .with_metric(self.dataflow_metric_for_target(target))
            .with_input_side(target.correlator_input_side(&RelayName::from(&self.identifier)))
            .with_routes(self.dataflow_routes_to(target, kind))
    }

    /// Materialized-state dependencies drawn as state links. Every declaration is included; the
    /// generator's own source relay arrives here as well as through its converted flow edge, and
    /// the two are identical so the graph's edge deduplication keeps exactly one.
    fn dataflow_state_link_edges(&self) -> Vec<DataflowEdge> {
        self.config
            .materialized_state_relays()
            .into_iter()
            .map(|relay| {
                DataflowEdge::data(
                    format!("{}:{}", ModelKind::Relay.as_str(), relay.as_str()),
                    self.dataflow_id(),
                    DataflowEdgeKind::StateLink,
                )
            })
            .collect()
    }

    /// Whether this node is the relay `target` samples as a generator's source. The graph joins
    /// them by a route edge, but the generator reads the relay's materialized state rather than
    /// receiving its records.
    fn is_generator_source_of(&self, target: &Self) -> bool {
        target.kind == ModelKind::Generator
            && target.reads_materialized_state_from(&RelayName::from(&self.identifier))
    }

    /// How data moves from this node to `target` along an edge of `kind`, or `None` when nothing
    /// travels along it. A generator's source relay reaches it as state, not as a route.
    pub(in crate::registry) fn data_hop_to(
        &self,
        target: &Self,
        kind: EdgeKind,
    ) -> Option<DataHop> {
        let hop = kind.data_hop()?;
        if hop == DataHop::Route && self.is_generator_source_of(target) {
            return Some(DataHop::StateRead);
        }
        Some(hop)
    }

    fn reads_materialized_state_from(&self, relay: &RelayName) -> bool {
        self.config
            .materialized_state_relays()
            .into_iter()
            .any(|declared| declared == relay)
    }

    /// Which side of a correlator an input relay enters. Correlators are the only nodes whose
    /// inputs are distinguishable, and the console labels the two sides.
    fn correlator_input_side(&self, source: &RelayName) -> Option<DataflowInputSide> {
        let Model::Correlator(correlator) = self.config.as_ref() else {
            return None;
        };
        if correlator.left.from.iter().any(|relay| relay == source) {
            return Some(DataflowInputSide::Left);
        }
        correlator
            .right
            .from
            .iter()
            .any(|relay| relay == source)
            .then_some(DataflowInputSide::Right)
    }

    /// How many declared routes this node sends to `target`. Several routes to one relay are
    /// drawn as a single edge, so the count is what tells the reader they were collapsed.
    fn dataflow_routes_to(&self, target: &Self, kind: DataflowEdgeKind) -> u32 {
        if kind != DataflowEdgeKind::Data || target.kind != ModelKind::Relay {
            return 1;
        }
        let Some(outputs) = self.config.output_routes() else {
            return 1;
        };
        let routes = outputs
            .routes
            .iter()
            .filter(|route| route.relay == RelayName::from(&target.identifier))
            .count();
        u32::try_from(routes).unwrap_or(u32::MAX).max(1)
    }

    fn dataflow_metric_for_target(&self, target: &ActiveNode) -> DataflowMetricRef {
        if let ModelKind::Relay = target.kind {
            return DataflowMetricRef::new(
                self.kind.as_str().to_ascii_uppercase(),
                self.identifier.as_str(),
                "sent",
                Some(target.identifier.as_str().to_string()),
            );
        }
        DataflowMetricRef::new(
            target.kind.as_str().to_ascii_uppercase(),
            target.identifier.as_str(),
            "received",
            Some(self.identifier.as_str().to_string()),
        )
    }

    fn to_dataflow_node(&self, schemas: &HashMap<ModelName, CreateSchema>) -> DataflowNode {
        let node = DataflowNode::new(
            self.dataflow_id(),
            self.identifier.as_str(),
            self.dataflow_role(),
        )
        .with_parametrization(self.dataflow_parametrization());
        match self.config.as_ref() {
            Model::Relay(relay) => {
                let Some(schema) = schemas.get(&ModelName::from(&relay.schema)) else {
                    return node;
                };
                node.with_schema(
                    schema.name.as_str(),
                    schema
                        .fields
                        .iter()
                        .map(dataflow_schema_field)
                        .collect::<Vec<_>>(),
                )
            }
            _ => node,
        }
    }

    fn dataflow_role(&self) -> DataflowNodeRole {
        match self.kind {
            ModelKind::Ingestor => DataflowNodeRole::Ingestor {
                transport: ingestor_subtype(self.config.as_ref()).to_string(),
            },
            ModelKind::Emitter => DataflowNodeRole::Emitter {
                transport: emitter_subtype(self.config.as_ref()).to_string(),
            },
            ModelKind::Relay => DataflowNodeRole::Relay,
            kind => DataflowNodeRole::Processor {
                processor: dataflow_processor_kind(kind).verified(
                    "only nodes accepted by is_dataflow_node reach here, and the kinds left after \
                     ingestor, emitter and relay all map to a processor",
                ),
            },
        }
    }

    /// The parametrization this node runs under, named as declared. Nodes that run once, outside
    /// any parametrization, resolve to none at all.
    fn dataflow_parametrization(&self) -> Option<DataflowParametrization> {
        let parametrization = self.resolved_parametrization.as_ref()?;
        let name = parametrization.parametrizer()?;
        let schema = parametrization
            .schema()
            .verified("a resolved parametrizer always carries its resolved schema");
        Some(DataflowParametrization {
            parametrizer: name.as_str().to_string(),
            key_schema: schema.name.as_str().to_string(),
            key_fields: parametrization
                .field_names()
                .map(|field| field.as_str().to_string())
                .collect(),
        })
    }

    pub(in crate::registry) fn is_dataflow_node(&self) -> bool {
        matches!(
            self.kind,
            ModelKind::Ingestor
                | ModelKind::Relay
                | ModelKind::Generator
                | ModelKind::Inferencer
                | ModelKind::WasmProcessor
                | ModelKind::Reingestor
                | ModelKind::Correlator
                | ModelKind::Junction
                | ModelKind::Deduplicator
                | ModelKind::Reorderer
                | ModelKind::WindowProcessor
                | ModelKind::Emitter
        )
    }
}

fn dataflow_schema_field(field: &SchemaField) -> DataflowSchemaField {
    DataflowSchemaField {
        name: field.name.as_str().to_string(),
        ty: parse_as_to_dataflow_label(&field.ty),
        optional: field.optional,
        sensitive: field.sensitive,
    }
}

fn parse_as_to_dataflow_label(ty: &ParseAsType) -> String {
    match ty {
        ParseAsType::U8 => "U8".to_string(),
        ParseAsType::I8 => "I8".to_string(),
        ParseAsType::U16 => "U16".to_string(),
        ParseAsType::I16 => "I16".to_string(),
        ParseAsType::U32 => "U32".to_string(),
        ParseAsType::I32 => "I32".to_string(),
        ParseAsType::U64 => "U64".to_string(),
        ParseAsType::I64 => "I64".to_string(),
        ParseAsType::Bool => "BOOL".to_string(),
        ParseAsType::String => "STRING".to_string(),
        ParseAsType::Bytes => "BYTES".to_string(),
        ParseAsType::Datetime => "DATETIME".to_string(),
        ParseAsType::Duration => "DURATION".to_string(),
        ParseAsType::Decimal(decimal) => decimal.to_string(),
        ParseAsType::F32 => "F32".to_string(),
        ParseAsType::F64 => "F64".to_string(),
        ParseAsType::Array { element, len } => {
            format!("ARRAY<{}, {}>", parse_as_to_dataflow_label(element), len)
        }
        ParseAsType::Vec { element } => format!("VEC<{}>", parse_as_to_dataflow_label(element)),
    }
}

/// The pair an ingestor reads, as its statement's head names it.
fn ingestor_subtype(model: &Model) -> &str {
    let Model::Ingestor(ingestor) = model else {
        return "INGESTOR";
    };
    ingestor.input.source_phrase()
}

fn emitter_subtype(model: &Model) -> &str {
    let Model::Emitter(emitter) = model else {
        return "EMITTER";
    };
    emitter.connector.kind().phrase()
}

const fn dataflow_processor_kind(kind: ModelKind) -> Option<DataflowProcessorKind> {
    match kind {
        ModelKind::Junction => Some(DataflowProcessorKind::Junction),
        ModelKind::Deduplicator => Some(DataflowProcessorKind::Deduplicator),
        ModelKind::Correlator => Some(DataflowProcessorKind::Correlator),
        ModelKind::Reorderer => Some(DataflowProcessorKind::Reorderer),
        ModelKind::WindowProcessor => Some(DataflowProcessorKind::WindowProcessor),
        ModelKind::WasmProcessor => Some(DataflowProcessorKind::WasmProcessor),
        ModelKind::Inferencer => Some(DataflowProcessorKind::Inferencer),
        ModelKind::Generator => Some(DataflowProcessorKind::Generator),
        ModelKind::Reingestor => Some(DataflowProcessorKind::Reingestor),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum EdgeKind {
    RequiredBy,
    SendsTo,
    CorrelationTimeout,
    MessageError,
    MaterializedState,
}

impl EdgeKind {
    const fn is_visible_dataflow_edge(self) -> bool {
        self.is_runtime_flow_edge()
    }

    pub(in crate::registry) const fn is_runtime_flow_edge(self) -> bool {
        match self {
            Self::RequiredBy | Self::MaterializedState => false,
            Self::SendsTo | Self::CorrelationTimeout | Self::MessageError => true,
        }
    }

    /// Whether placement rules follow this edge: a route or a correlation timeout that delivers
    /// rows to the node it names. A route from error arms to their error relay is no placement
    /// hop, so no rule covers it and no corridor runs through it. A materialized-state read is a
    /// placement hop of its own, which placement adds from the reader's declaration.
    pub(in crate::registry) const fn is_placement_hop_edge(self) -> bool {
        match self {
            Self::SendsTo | Self::CorrelationTimeout => true,
            Self::RequiredBy | Self::MessageError | Self::MaterializedState => false,
        }
    }

    pub(in crate::registry) const fn propagates_impact_downstream(self) -> bool {
        matches!(
            self,
            Self::SendsTo | Self::CorrelationTimeout | Self::MessageError | Self::MaterializedState
        )
    }

    pub(in crate::registry) const fn is_configuration_dependency(self) -> bool {
        matches!(self, Self::RequiredBy | Self::MaterializedState)
    }

    /// How data moves along this edge, or `None` for a configuration dependency, along which
    /// nothing travels. A domain's graph has no loop through the edges that carry data.
    pub(in crate::registry) const fn data_hop(self) -> Option<DataHop> {
        match self {
            Self::SendsTo => Some(DataHop::Route),
            Self::MessageError => Some(DataHop::ErrorRoute),
            Self::CorrelationTimeout => Some(DataHop::CorrelationTimeout),
            Self::MaterializedState => Some(DataHop::StateRead),
            Self::RequiredBy => None,
        }
    }

    pub(in crate::registry) const fn impact_kind(self) -> ImpactEdgeKind {
        match self {
            Self::RequiredBy => ImpactEdgeKind::ConfigurationDependency,
            Self::SendsTo => ImpactEdgeKind::Dataflow,
            Self::CorrelationTimeout => ImpactEdgeKind::CorrelationTimeout,
            Self::MessageError => ImpactEdgeKind::MessageError,
            Self::MaterializedState => ImpactEdgeKind::MaterializedState,
        }
    }
}

/// How many schedulable nodes rows pass before they reach the node at `index`, following routes,
/// error routes and correlation timeouts upstream. The graph is a validated one, which has no
/// loops, so every walk upstream ends at the graph's sources.
pub(in crate::registry) fn schedulable_depth(
    graph: &DiGraph<ActiveNode, EdgeKind>,
    index: NodeIndex,
    cache: &mut HashMap<NodeIndex, usize>,
) -> usize {
    if let Some(depth) = cache.get(&index) {
        return *depth;
    }

    let mut max_depth = 0usize;
    for edge in graph.edges_directed(index, Direction::Incoming) {
        if !edge.weight().is_runtime_flow_edge() {
            continue;
        }
        let source = edge.source();
        let source_node = graph
            .node_weight(source)
            .verified("this endpoint comes from an edge of the same graph");
        let source_depth = schedulable_depth(graph, source, cache);
        let candidate_depth = if is_schedulable_model(source_node.config.as_ref()) {
            source_depth
                .checked_add(1)
                .assured("a depth counts the nodes of one domain's graph, far below usize::MAX")
        } else {
            source_depth
        };
        max_depth = max_depth.max(candidate_depth);
    }

    cache.insert(index, max_depth);
    max_depth
}

pub(in crate::registry) fn is_schedulable_model(model: &Model) -> bool {
    model.kind().is_schedulable()
}

pub(in crate::registry) fn expect_kind(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    referenced: impl Into<ModelName>,
    expected_kind: ModelKind,
) -> Result<NodeIndex, Report<RegistryError>> {
    expect_node(
        domain,
        identifier,
        models,
        indices,
        &NodeRef::new(expected_kind, referenced),
    )
}

pub(in crate::registry) fn expect_node(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    referenced: &NodeRef,
) -> Result<NodeIndex, Report<RegistryError>> {
    models.get(referenced).ok_or_else(|| {
        Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: referenced.kind.as_str(),
            reference: referenced.identifier.as_str().to_string(),
        })
    })?;

    Ok(*indices
        .get(referenced)
        .verified("the reference was resolved above, and every resolved model has an index"))
}

pub(in crate::registry) fn has_required_by_cycle(graph: &DiGraph<ActiveNode, EdgeKind>) -> bool {
    let mut required_by_graph = DiGraph::<(), ()>::new();
    let mut node_map = HashMap::new();

    for index in graph.node_indices() {
        node_map.insert(index, required_by_graph.add_node(()));
    }

    for edge in graph.edge_references() {
        if !edge.weight().is_configuration_dependency() {
            continue;
        }
        let source = *node_map
            .get(&edge.source())
            .verified("this endpoint comes from an edge of the same graph");
        let target = *node_map
            .get(&edge.target())
            .verified("this endpoint comes from an edge of the same graph");
        required_by_graph.add_edge(source, target, ());
    }

    is_cyclic_directed(&required_by_graph)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::BTreeSet;

    use nervix_models::{
        CorrelationTimeoutAction, CorrelationTimeoutPolicy, CreateWindowProcessor,
        MaterializedRelayState, MaterializedStateDependency, MaterializedStatePolicy,
        NodeParametrization, RouteParametrization,
    };

    use super::*;
    use crate::registry::{
        test_fixtures::{
            branch_schema, client_model, codec, emitter, error_arms,
            explicitly_unparametrized_relay, full_graph_batch, inferencer_from_plexus,
            ingestor_with_params, junction, materialized_relay, named, parametrizer_for_relay,
            processor, relay_parametrized_by_relay_parametrizer, relay_parametrized_like, schema,
            unparametrized_correlator, unparametrized_ingestor, wasm_processor, window_processor,
            wire_schema,
        },
        view::Registry,
    };

    #[test]
    fn automatic_placement_keeps_the_committed_labels_of_a_recreated_relay() {
        let domain = named("label_recovery");
        let schema = schema("event");
        let mut relay = explicitly_unparametrized_relay("events", "event");
        *relay.labels_mut() = serde_json::from_value(serde_json::json!({
            "generation": "first",
            "owner": "Operations"
        }))
        .assured("the deleted relay's labels are valid");
        let relay_id = relay.node_ref();
        let models = [schema, relay].into_iter().collect();
        let cached = DomainState::build(&domain, &models)
            .assured("the cached graph is valid")
            .graph;

        let records = Default::default();
        let mut committed = cached
            .schedule_for_domain(&domain, &[], 0, None, &records)
            .assured("the graph can be scheduled before nodes are available");
        let recreated = committed
            .schedule
            .nodes
            .get_mut(&relay_id)
            .assured("the recreated relay has the same reference as the deleted one");
        let labels = serde_json::from_value(serde_json::json!({ "generation": "second" }))
            .assured("the recreated relay's labels are valid");
        *recreated.config.labels_mut() = labels;

        // The consensus snapshot has caught up, but the local graph still holds the deleted relay.
        let graph = cached
            .with_committed_models(&committed.schedule)
            .assured("the committed Models form a valid graph");
        let planned = graph
            .schedule_for_domain(&domain, &[], 0, Some(&committed), &records)
            .assured("automatic placement can plan from the committed graph");

        assert_eq!(planned.schedule.nodes, committed.schedule.nodes);
    }

    /// An external node's identity spells what names it and the side that reaches it as the
    /// vocabulary does: a configured client by its model kind, in lower case, and the applications a
    /// client ingestor serves by their connector's keyword.
    #[test]
    fn an_external_node_is_named_by_the_vocabulary_on_each_side() {
        assert_eq!(
            ActiveNode::dataflow_client_id(
                ModelKind::Client.as_str(),
                ModelKind::Ingestor,
                "broker"
            ),
            "client_ingestor:broker"
        );
        assert_eq!(
            ActiveNode::dataflow_client_id(
                ModelKind::Endpoint.as_str(),
                ModelKind::Ingestor,
                "web"
            ),
            "endpoint_ingestor:web"
        );
        assert_eq!(
            ActiveNode::dataflow_client_id(ConnectorKind::Client, ModelKind::Ingestor, "orders_in"),
            "CLIENT_ingestor:orders_in"
        );
        assert_eq!(
            ActiveNode::dataflow_client_id(
                ModelKind::Client.as_str(),
                ModelKind::Emitter,
                "broker"
            ),
            "client_emitter:broker"
        );
    }

    #[test]
    fn window_model_change_changes_its_state_fingerprint() {
        fn fingerprint(width: u64) -> SchemaFingerprint {
            let registry = Registry::new();
            let domain = DomainName::parse("default").expect("valid domain");
            let mut window = window_processor(
                "window",
                "notifications",
                "summaries",
                "SET value = FIRST(input.value)",
            );
            let Model::WindowProcessor(processor) = &mut window else {
                unreachable!("the fixture constructs a window processor");
            };
            processor.width.messages = Some(width);
            registry
                .apply_batch(
                    &domain,
                    vec![
                        schema("event_schema"),
                        relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
                        relay_parametrized_like("summaries", "event_schema", "notifications"),
                        branch_schema("value_branch", &["value"]),
                        parametrizer_for_relay("notifications", "value_branch"),
                        window,
                    ],
                )
                .expect("window graph should validate");
            let graph = registry.active_graph(&domain).expect("graph should exist");
            let node = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("window"));
            let index = graph.indices[&node];
            graph.schema_fingerprint_for_index(index)
        }

        assert_ne!(fingerprint(10), fingerprint(12));
    }

    /// A record a correlator saved keeps its meaning only while its side, its key, the way it is
    /// chosen and the materialized relays it observed stay what they were. Both sides here read one
    /// schema, so nothing but the definition tells one side's records from the other's.
    #[test]
    fn a_correlators_state_fingerprint_binds_what_gives_its_waiting_records_their_meaning() {
        fn fingerprint(
            change: impl FnOnce(&mut nervix_models::CreateCorrelator),
        ) -> SchemaFingerprint {
            let registry = Registry::new();
            let domain = DomainName::parse("default").expect("valid domain");
            let Model::Correlator(mut correlator) = unparametrized_correlator(
                "match_events",
                "left_events",
                "right_events",
                "matched_events",
            ) else {
                unreachable!("the fixture constructs a correlator");
            };
            change(&mut correlator);
            registry
                .apply_batch(
                    &domain,
                    vec![
                        schema("event_schema"),
                        explicitly_unparametrized_relay("left_events", "event_schema"),
                        explicitly_unparametrized_relay("right_events", "event_schema"),
                        explicitly_unparametrized_relay("matched_events", "event_schema"),
                        observed_relay("profiles"),
                        observed_relay("discounts"),
                        Model::Correlator(correlator),
                    ],
                )
                .expect("correlator graph should validate");
            let graph = registry.active_graph(&domain).expect("graph should exist");
            let node = NodeRef::new(ModelKind::Correlator, named::<ModelName>("match_events"));
            let index = graph.indices[&node];
            graph.schema_fingerprint_for_index(index)
        }
        fn observed_relay(name: &str) -> Model {
            let Model::Relay(mut relay) = explicitly_unparametrized_relay(name, "event_schema")
            else {
                unreachable!("the relay fixture constructs a relay");
            };
            relay.materialized_state = Some(MaterializedRelayState::LastByTimestamp);
            Model::Relay(relay)
        }
        fn observes(relay: &str) -> Vec<MaterializedStateDependency> {
            vec![MaterializedStateDependency {
                relay: named(relay),
                policy: MaterializedStatePolicy::RequiredSkip,
            }]
        }

        let declared = fingerprint(|_| {});
        let redefined = [
            fingerprint(|correlator| std::mem::swap(&mut correlator.left, &mut correlator.right)),
            fingerprint(|correlator| {
                let lowered =
                    nervix_plexus::parse_route_construction("SET value = lower(left.value)")
                        .expect("the key construction must parse");
                correlator.correlate_by.left.inherit = None;
                correlator.correlate_by.left.assignments = lowered.assignments;
            }),
            fingerprint(|correlator| {
                correlator.match_policy = CorrelatorMatchPolicy::Latest;
            }),
            fingerprint(|correlator| correlator.materialized_state = observes("profiles")),
            fingerprint(|correlator| correlator.materialized_state = observes("discounts")),
        ];
        let distinct = redefined.iter().copied().collect::<HashSet<_>>();
        assert_eq!(distinct.len(), redefined.len());
        assert!(!distinct.contains(&declared));

        // A record's time and what happens once it is up are read when they apply, so a saved
        // record keeps its meaning under others.
        assert_eq!(
            declared,
            fingerprint(|correlator| {
                correlator.max_time = "1h".to_string();
                correlator.timeout_policy = CorrelationTimeoutPolicy {
                    left: CorrelationTimeoutAction::Drop,
                    right: CorrelationTimeoutAction::Drop,
                };
            })
        );
    }

    /// What becomes of an error says nothing about the rows a window retains, so a window that
    /// changes only its error arms, its own or a route's, goes on from the rows it holds. Another
    /// construction gives them another meaning.
    #[test]
    fn a_windows_error_arms_are_no_part_of_its_state_fingerprint() {
        fn fingerprint(change: impl FnOnce(&mut CreateWindowProcessor)) -> SchemaFingerprint {
            let registry = Registry::new();
            let domain = DomainName::parse("default").expect("valid domain");
            let mut window = window_processor(
                "window",
                "notifications",
                "summaries",
                "SET value = FIRST(input.value)",
            );
            let Model::WindowProcessor(processor) = &mut window else {
                unreachable!("the fixture constructs a window processor");
            };
            change(processor);
            registry
                .apply_batch(
                    &domain,
                    vec![
                        schema("event_schema"),
                        relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
                        relay_parametrized_like("summaries", "event_schema", "notifications"),
                        branch_schema("value_branch", &["value"]),
                        parametrizer_for_relay("notifications", "value_branch"),
                        window,
                    ],
                )
                .expect("window graph should validate");
            let graph = registry.active_graph(&domain).expect("graph should exist");
            let node = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("window"));
            let index = graph.indices[&node];
            graph.schema_fingerprint_for_index(index)
        }

        let declared = fingerprint(|_| {});
        assert_eq!(
            declared,
            fingerprint(|window| window.error_arms = error_arms("ON ANY ERROR LOG"))
        );
        assert_eq!(
            declared,
            fingerprint(|window| {
                window.output_routes.routes[0].error_arms = error_arms("ON ANY ERROR LOG");
            })
        );
        assert_ne!(
            declared,
            fingerprint(|window| {
                window.output_routes.routes[0].construction =
                    nervix_plexus::parse_route_construction("SET value = LAST(input.value)")
                        .expect("window route construction must parse");
            })
        );
    }

    /// The rows a reorderer saved carry the keys its ordering gave them, so another construction of
    /// the same key schema starts a new state lifetime rather than merging rows ordered two ways.
    /// How long it holds a row is no part of what the saved rows mean.
    #[test]
    fn another_ordering_changes_its_reorderers_state_fingerprint() {
        fn fingerprint(order: &str, max_time: &str) -> SchemaFingerprint {
            let registry = Registry::new();
            let domain = DomainName::parse("default").expect("valid domain");
            let two_strings = |name: &str| {
                let Model::Schema(mut event) = schema(name) else {
                    unreachable!("the schema fixture constructs a schema");
                };
                let mut second = event.fields[0].clone();
                second.name = named("second");
                event.fields.push(second);
                Model::Schema(event)
            };
            let reorderer = nervix_plexus::reorderer::parse_create_reorderer(&format!(
                "CREATE REORDERER release FROM incoming BY SCHEMA release_order SET value = \
                 {order} MAX TIME {max_time} UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH \
                 IMMEDIATE;"
            ))
            .expect("the fixture reorderer parses")
            .body;
            registry
                .apply_batch(
                    &domain,
                    vec![
                        two_strings("event"),
                        schema("release_order"),
                        explicitly_unparametrized_relay("incoming", "event"),
                        explicitly_unparametrized_relay("outgoing", "event"),
                        Model::Reorderer(reorderer),
                    ],
                )
                .expect("reorderer graph should validate");
            let graph = registry.active_graph(&domain).expect("graph should exist");
            let node = NodeRef::new(ModelKind::Reorderer, named::<ModelName>("release"));
            let index = graph.indices[&node];
            graph.schema_fingerprint_for_index(index)
        }

        let declared = fingerprint("input.value", "1h");
        assert_ne!(declared, fingerprint("input.second", "1h"));
        assert_eq!(declared, fingerprint("input.value", "2h"));
    }

    /// The state schema lays out an inferencer's carried record field by field in its declared
    /// order, so the same inferencer over a reordered state schema starts a new state lifetime
    /// rather than reading one field's tensor as another's.
    #[test]
    fn a_reordered_state_schema_changes_its_inferencers_state_fingerprint() {
        fn array(len: u32) -> nervix_models::ParseAsType {
            nervix_models::ParseAsType::Array {
                element: Box::new(nervix_models::ParseAsType::F32),
                len: std::num::NonZeroU32::new(len).expect("a fixture length is positive"),
            }
        }
        fn typed_schema(name: &str, fields: Vec<(&str, nervix_models::ParseAsType)>) -> Model {
            Model::Schema(nervix_models::CreateSchema {
                labels: Default::default(),
                name: named(name),
                fields: fields
                    .into_iter()
                    .map(|(field, ty)| nervix_models::SchemaField {
                        name: named(field),
                        ty,
                        optional: false,
                        sensitive: false,
                    })
                    .collect(),
            })
        }
        fn fingerprint(state_fields: Vec<(&str, nervix_models::ParseAsType)>) -> SchemaFingerprint {
            let registry = Registry::new();
            let domain = DomainName::parse("default").expect("valid domain");
            let inferencer = inferencer_from_plexus(
                "CREATE INFERENCER running FROM features USING RESOURCE inference VERSION 1 FILE \
                 'models/paired_running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'features' \
                 DENSE TENSOR<F32>[2] = input.vector, 'carry_total' DENSE TENSOR<F32>[2] = \
                 state.total, 'carry-count' DENSE TENSOR<F32>[] = state.count } STATE SCHEMA \
                 paired_state INITIALIZE { total = ZEROS, count = ZEROS } SAVE { total = \
                 'next_total' DENSE TENSOR<F32>[2], count = 'next-count' DENSE TENSOR<F32>[] } \
                 OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } UNPARAMETRIZED TO scored SET \
                 score = score FLUSH IMMEDIATE;",
            );
            registry
                .apply_batch(
                    &domain,
                    vec![
                        typed_schema("features", vec![("vector", array(2))]),
                        typed_schema("scored", vec![("score", array(1))]),
                        typed_schema("paired_state", state_fields),
                        explicitly_unparametrized_relay("features", "features"),
                        explicitly_unparametrized_relay("scored", "scored"),
                        Model::Inferencer(inferencer),
                    ],
                )
                .expect("inferencer graph should validate");
            let graph = registry.active_graph(&domain).expect("graph should exist");
            let node = NodeRef::new(ModelKind::Inferencer, named::<ModelName>("running"));
            let index = graph.indices[&node];
            graph.schema_fingerprint_for_index(index)
        }

        let declared = fingerprint(vec![
            ("total", array(2)),
            ("count", nervix_models::ParseAsType::F32),
        ]);
        let reordered = fingerprint(vec![
            ("count", nervix_models::ParseAsType::F32),
            ("total", array(2)),
        ]);
        assert_ne!(declared, reordered);
    }

    #[test]
    fn apply_batch_builds_full_graph_in_single_batch() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(&domain, full_graph_batch())
            .expect("full graph batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        assert_eq!(graph.node_count(), 12);
        assert_eq!(graph.edge_count(), 22);
    }

    #[test]
    fn impact_traversal_distinguishes_flow_state_and_configuration_dependencies() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");
        let mut state_model = explicitly_unparametrized_relay("state", "event_schema");
        let Model::Relay(state) = &mut state_model else {
            unreachable!("the relay fixture constructs a relay model");
        };
        state.materialized_state = Some(MaterializedRelayState::LastByTimestamp);
        let mut consumer_model = junction("consume", &["input"], "output");
        let Model::Junction(consumer) = &mut consumer_model else {
            unreachable!("the junction fixture constructs a junction model");
        };
        consumer.parametrized_by = NodeParametrization::unparametrized();
        for route in &mut consumer.output_routes.routes {
            route.parametrization = Some(RouteParametrization::Unparametrized);
        }
        consumer
            .materialized_state
            .push(MaterializedStateDependency {
                relay: named("state"),
                policy: MaterializedStatePolicy::RequiredSkip,
            });

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    explicitly_unparametrized_relay("input", "event_schema"),
                    state_model,
                    explicitly_unparametrized_relay("output", "event_schema"),
                    consumer_model,
                ],
            )
            .expect("the state-dependent graph should validate");
        let graph = registry
            .active_graph(&domain)
            .expect("the graph should be installed");

        let state_impact =
            graph.downstream_impact(&NodeRef::new(ModelKind::Relay, named::<ModelName>("state")));
        let state_nodes = state_impact
            .nodes
            .iter()
            .map(|coverage| coverage.node.clone())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            state_nodes,
            BTreeSet::from([
                NodeRef::new(ModelKind::Relay, named::<ModelName>("state")),
                NodeRef::new(ModelKind::Junction, named::<ModelName>("consume")),
                NodeRef::new(ModelKind::Relay, named::<ModelName>("output")),
            ])
        );
        assert!(state_impact.edges.iter().any(|edge| {
            edge.source.node.kind == ModelKind::Relay
                && edge.source.node.identifier == named::<ModelName>("state")
                && edge.target.node.kind == ModelKind::Junction
                && edge.kind == nervix_models::ImpactEdgeKind::MaterializedState
        }));
        let affected_topology = graph.with_configuration_dependencies(&state_impact);
        let parallel_input_edges = affected_topology
            .edges
            .iter()
            .filter(|edge| {
                edge.source.node == NodeRef::new(ModelKind::Relay, named::<ModelName>("input"))
                    && edge.target.node
                        == NodeRef::new(ModelKind::Junction, named::<ModelName>("consume"))
            })
            .map(|edge| edge.kind)
            .collect::<BTreeSet<_>>();
        assert_eq!(
            parallel_input_edges,
            BTreeSet::from([
                nervix_models::ImpactEdgeKind::ConfigurationDependency,
                nervix_models::ImpactEdgeKind::Dataflow,
            ])
        );

        let configuration_impact = graph.downstream_impact(&NodeRef::new(
            ModelKind::Schema,
            named::<ModelName>("event_schema"),
        ));
        assert_eq!(configuration_impact.nodes.len(), 1);
        assert!(configuration_impact.edges.is_empty());
    }

    #[test]
    fn dataflow_graph_includes_deduplicator_between_two_relays() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    relay_parametrized_by_relay_parametrizer("raw_events", "event_schema"),
                    relay_parametrized_like("deduped_events", "event_schema", "raw_events"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer_for_relay("raw_events", "value_branch"),
                    ingestor_with_params(
                        "ingest_events",
                        "raw_events",
                        "event_codec",
                        "broker_in",
                        &["value"],
                    ),
                    processor("dedup_events", "raw_events", "deduped_events"),
                ],
            )
            .expect("deduplicator graph should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        assert_eq!(
            graph.dataflow_graph_counts(),
            DataflowGraphCounts {
                nodes: 3,
                relays: 2,
            }
        );
        let dataflow_graph = graph.to_dataflow_graph(domain.as_str());

        let node_ids = dataflow_graph
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>();
        assert!(
            node_ids.contains(&"relay:raw_events"),
            "raw relay missing from {node_ids:?}"
        );
        assert!(
            node_ids.contains(&"deduplicator:dedup_events"),
            "deduplicator missing from {node_ids:?}"
        );
        assert!(
            node_ids.contains(&"relay:deduped_events"),
            "deduped relay missing from {node_ids:?}"
        );
        let parametrizations = dataflow_graph
            .nodes
            .iter()
            .map(|node| {
                (
                    node.id.as_str(),
                    node.parametrization.as_ref().map(|parametrization| {
                        (
                            parametrization.parametrizer.as_str(),
                            parametrization.key_schema.as_str(),
                        )
                    }),
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(parametrizations.get("ingestor:ingest_events"), Some(&None));
        assert_eq!(
            parametrizations.get("relay:raw_events"),
            Some(&Some(("by_raw_events", "value_branch")))
        );
        assert_eq!(
            parametrizations.get("relay:deduped_events"),
            Some(&Some(("by_raw_events", "value_branch")))
        );
        let edges = dataflow_graph
            .edges
            .iter()
            .map(|edge| (edge.source.as_str(), edge.target.as_str()))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            edges,
            std::collections::BTreeSet::from([
                ("client_ingestor:broker_in", "ingestor:ingest_events"),
                ("ingestor:ingest_events", "relay:raw_events"),
                ("relay:raw_events", "deduplicator:dedup_events"),
                ("deduplicator:dedup_events", "relay:deduped_events"),
            ])
        );
    }

    #[test]
    fn dataflow_graph_includes_wasm_processor_between_two_relays() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    explicitly_unparametrized_relay("raw_events", "event_schema"),
                    explicitly_unparametrized_relay("filtered_events", "event_schema"),
                    unparametrized_ingestor(
                        "ingest_events",
                        "raw_events",
                        "event_codec",
                        "broker_in",
                    ),
                    wasm_processor("filter_events", "raw_events", "filtered_events"),
                ],
            )
            .expect("wasm processor graph should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let dataflow_graph = graph.to_dataflow_graph(domain.as_str());

        let node_ids = dataflow_graph
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>();
        assert!(
            node_ids.contains(&"relay:raw_events"),
            "raw relay missing from {node_ids:?}"
        );
        assert!(
            node_ids.contains(&"wasm_processor:filter_events"),
            "wasm processor missing from {node_ids:?}"
        );
        assert!(
            node_ids.contains(&"relay:filtered_events"),
            "filtered relay missing from {node_ids:?}"
        );
        let edges = dataflow_graph
            .edges
            .iter()
            .map(|edge| (edge.source.as_str(), edge.target.as_str()))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            edges,
            std::collections::BTreeSet::from([
                ("client_ingestor:broker_in", "ingestor:ingest_events"),
                ("ingestor:ingest_events", "relay:raw_events"),
                ("relay:raw_events", "wasm_processor:filter_events"),
                ("wasm_processor:filter_events", "relay:filtered_events"),
            ])
        );
    }

    #[test]
    fn dataflow_graph_keeps_reused_ingest_and_emit_client_nodes_separate() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker"),
                    explicitly_unparametrized_relay("raw_events", "event_schema"),
                    unparametrized_ingestor("ingest_events", "raw_events", "event_codec", "broker"),
                    emitter("emit_events", "raw_events", "event_codec", "broker"),
                ],
            )
            .expect("client reuse graph should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let dataflow_graph = graph.to_dataflow_graph(domain.as_str());

        let node_ids = dataflow_graph
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(
            node_ids.contains("client_ingestor:broker"),
            "ingestor client missing from {node_ids:?}"
        );
        assert!(
            node_ids.contains("client_emitter:broker"),
            "emitter client missing from {node_ids:?}"
        );
        let edges = dataflow_graph
            .edges
            .iter()
            .map(|edge| (edge.source.as_str(), edge.target.as_str()))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            edges,
            std::collections::BTreeSet::from([
                ("client_ingestor:broker", "ingestor:ingest_events"),
                ("ingestor:ingest_events", "relay:raw_events"),
                ("relay:raw_events", "emitter:emit_events"),
                ("emitter:emit_events", "client_emitter:broker"),
            ])
        );
        let emitter_metric = dataflow_graph
            .edges
            .iter()
            .find(|edge| edge.target == "client_emitter:broker")
            .and_then(|edge| edge.metric.as_ref())
            .expect("single-input emitter edge must carry a metric");
        assert_eq!(emitter_metric.relay.as_deref(), Some("raw_events"));
    }

    #[test]
    fn dataflow_graph_includes_correlator_between_input_and_output_relays() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    explicitly_unparametrized_relay("left_events", "event_schema"),
                    explicitly_unparametrized_relay("right_events", "event_schema"),
                    explicitly_unparametrized_relay("matched_events", "event_schema"),
                    explicitly_unparametrized_relay("uncorrelated_left_events", "event_schema"),
                    explicitly_unparametrized_relay("uncorrelated_right_events", "event_schema"),
                    explicitly_unparametrized_relay("correlator_errors", "event_schema"),
                    {
                        let Model::Correlator(mut correlator) = unparametrized_correlator(
                            "match_events",
                            "left_events",
                            "right_events",
                            "matched_events",
                        ) else {
                            unreachable!("helper must return correlator")
                        };
                        correlator.timeout_policy = CorrelationTimeoutPolicy {
                            left: CorrelationTimeoutAction::SendTo {
                                relay: named("uncorrelated_left_events"),
                            },
                            right: CorrelationTimeoutAction::SendTo {
                                relay: named("uncorrelated_right_events"),
                            },
                        };
                        correlator.output_routes.routes[0].error_arms = error_arms(
                            "ON ANY ERROR SEND TO correlator_errors SET value = left.value",
                        );
                        Model::Correlator(correlator)
                    },
                ],
            )
            .expect("correlator graph should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let dataflow_graph = graph.to_dataflow_graph(domain.as_str());

        let node_ids = dataflow_graph
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>();
        assert!(
            node_ids.contains(&"correlator:match_events"),
            "correlator missing from {node_ids:?}"
        );
        let edges = dataflow_graph
            .edges
            .iter()
            .map(|edge| (edge.source.as_str(), edge.target.as_str(), edge.kind))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            edges,
            std::collections::BTreeSet::from([
                (
                    "relay:left_events",
                    "correlator:match_events",
                    DataflowEdgeKind::Data,
                ),
                (
                    "relay:right_events",
                    "correlator:match_events",
                    DataflowEdgeKind::Data,
                ),
                (
                    "correlator:match_events",
                    "relay:matched_events",
                    DataflowEdgeKind::Data,
                ),
                (
                    "correlator:match_events",
                    "relay:uncorrelated_left_events",
                    DataflowEdgeKind::CorrelationTimeout,
                ),
                (
                    "correlator:match_events",
                    "relay:uncorrelated_right_events",
                    DataflowEdgeKind::CorrelationTimeout,
                ),
                (
                    "correlator:match_events",
                    "relay:correlator_errors",
                    DataflowEdgeKind::MessageError,
                ),
            ])
        );
        let impact = graph.downstream_impact(&NodeRef::new(
            ModelKind::Correlator,
            named::<ModelName>("match_events"),
        ));
        let impact_kinds = impact
            .edges
            .iter()
            .map(|edge| edge.kind)
            .collect::<BTreeSet<_>>();
        assert!(impact_kinds.contains(&nervix_models::ImpactEdgeKind::Dataflow));
        assert!(impact_kinds.contains(&nervix_models::ImpactEdgeKind::CorrelationTimeout));
        assert!(impact_kinds.contains(&nervix_models::ImpactEdgeKind::MessageError));
    }

    #[test]
    fn dataflow_graph_represents_materialized_state_with_the_relay_node() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    materialized_relay("state_txns", "event_schema"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer_for_relay("state_txns", "value_branch"),
                    ingestor_with_params(
                        "state_txns_ingestor",
                        "state_txns",
                        "event_codec",
                        "broker_in",
                        &["value"],
                    ),
                ],
            )
            .expect("materialized relay graph should succeed");

        let dataflow_graph = registry
            .active_graph(&domain)
            .expect("graph should be installed")
            .to_dataflow_graph(domain.as_str());

        let node_ids = dataflow_graph
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>();
        assert!(
            node_ids.contains(&"ingestor:state_txns_ingestor"),
            "ingestor missing from {node_ids:?}"
        );
        assert!(
            node_ids.contains(&"relay:state_txns"),
            "relay missing from {node_ids:?}"
        );
        let edges = dataflow_graph
            .edges
            .iter()
            .map(|edge| (edge.source.as_str(), edge.target.as_str()))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            edges,
            std::collections::BTreeSet::from([
                ("client_ingestor:broker_in", "ingestor:state_txns_ingestor"),
                ("ingestor:state_txns_ingestor", "relay:state_txns")
            ])
        );
    }

    #[test]
    fn dataflow_graph_draws_a_relay_nothing_reads_or_writes() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    explicitly_unparametrized_relay("raw_events", "event_schema"),
                ],
            )
            .expect("isolated relay graph should succeed");

        let dataflow_graph = registry
            .active_graph(&domain)
            .expect("graph should be installed")
            .to_dataflow_graph(domain.as_str());

        let node_ids = dataflow_graph
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(node_ids, vec!["relay:raw_events"]);
        let relay_node = dataflow_graph
            .nodes
            .first()
            .expect("the relay is the one drawn node");
        assert_eq!(relay_node.schema.as_deref(), Some("event_schema"));
        assert!(
            dataflow_graph.edges.is_empty(),
            "a relay nothing reads or writes has no edges, found {:?}",
            dataflow_graph.edges
        );
    }
}
