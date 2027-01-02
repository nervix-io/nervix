//! The most every node of a graph can hold in memory, worked out from what its statements declare.
//!
//! Layer: decisions.
//! - **Owns.** Which clause of which Model limits something its node holds, how often one unit holds
//!   it, how many branches one unit serves and how many partitions it reads, which nodes every
//!   server holds, and the memory plan of every node that follows.
//! - **Depends on.** The Models and units of a validated graph, its partition layouts, the
//!   vocabulary of memory plans, which emitters construct their records and the WASM host's charge
//!   for a table slot.
//! - **Must not know.** What memory a server has, where a unit is placed, how a plan is shown or how
//!   a node runs.
//!
//! Nothing here is measured or reserved. Something a node holds without a declared limit stays in
//! its plan with the reason, so the node's figure reads as the least it is planned to hold.
//!
//! A plan counts what a node keeps from one batch to the next, and leaves out the work in motion.
//! `docs/src/memory-planning.md` lists what each kind of node keeps and all that a plan leaves out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the memory plans declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BranchShares, CreateCorrelator, CreateDeduplicator, CreateEmitter, CreateGenerator,
    CreateInferencer, CreateIngestor, CreateJunction, CreateLookup, CreateParametrizer,
    CreateReingestor, CreateRelay, CreateReorderer, CreateWasmProcessor, CreateWindowProcessor,
    CrowdedParametrizer, EmitterInstances, ErrorArms, FlushPolicy, HeldPer, HoldingLimit,
    IngestQuiesceMode, IngestorInstances, InputCollectPolicy, MaterializedStateDependency,
    MaterializedStatePolicy, MemoryRequest, Model, ModelKind, NodeMemoryPlan, NodeMemoryPlanParts,
    NodeParametrization, NodeRef, ParametrizerName, PlannedHolding, PlannedHoldingKind,
    PlannedUnitRange, PlannedUnitRun, PlannedUnits, ProcessorInputs, ProcessorOutput,
    ProcessorOutputs, RelayName, RelayWrite, ResolvedParametrizerPartitions, RunningCopies,
    ScheduledDomain, Unit, UnitKind, UnlimitedHolding, WasmProcessorLimits, WindowStateLimit,
};
use nonzero_ext::nonzero;
use thiserror::Error;

use super::{
    graph::ActiveGraph, partition_epochs::PartitionEpochs, processor_plan::InferencerStatePlan,
};
use crate::emitter_execution_plan::EmitterExecutionPlan;

/// The saves of one branch's guest that its server holds at once.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the owner of a branch's guest saves holds the newest one and at most the one it \
                  is writing to the disk"
    )
)]
const GUEST_SAVES: NonZeroU64 = nonzero!(2u64);

/// A clause that writes the size of something its node holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(crate) enum SizeClause {
    #[strum(to_string = "COLLECT FOR")]
    Collect,
    #[strum(to_string = "FLUSH EACH")]
    Flush,
    #[strum(to_string = "ON QUIESCE BUFFER")]
    PausedInput,
}

/// Why the memory of a graph cannot be planned. Validation rules every one of them out for a graph
/// a statement made.
#[derive(Debug, Error)]
pub(crate) enum MemoryPlanningError {
    #[error(
        "{clause} of {} '{}' writes the size '{text}', which cannot be read: {refusal}",
        .node.kind.keyword_phrase(), .node.identifier
    )]
    UnreadableSize {
        node: NodeRef,
        clause: SizeClause,
        text: String,
        refusal: ubyte::Error,
    },
    #[error(
        "{} '{}' names {} '{}', which is not in its graph",
        .node.kind.keyword_phrase(), .node.identifier,
        .missing.kind.keyword_phrase(), .missing.identifier
    )]
    MissingReference { node: NodeRef, missing: NodeRef },
    #[error("cannot plan the memory of {} '{}'", .node.kind.keyword_phrase(), .node.identifier)]
    Plan { node: NodeRef },
}

/// The memory plan of every node of a graph that holds anything, before its units have servers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GraphMemory {
    plans: BTreeMap<NodeRef, NodeMemoryPlan>,
    /// The nodes whose one unit runs on every server that runs the domain.
    everywhere: BTreeSet<NodeRef>,
    /// Every parametrizer whose input has more partitions than its `MAX BRANCHES`.
    crowded: BTreeMap<ParametrizerName, CrowdedParametrizer>,
}

impl GraphMemory {
    /// The plans of a graph that is about to be scheduled. `partitions` is the layout of every
    /// parametrizer whose number of partitions is known, and `epochs` what a change of it keeps
    /// scheduled.
    pub(in crate::registry) fn of_graph(
        graph: &ActiveGraph,
        partitions: &BTreeMap<ParametrizerName, ResolvedParametrizerPartitions>,
        epochs: &PartitionEpochs,
    ) -> error_stack::Result<Self, MemoryPlanningError> {
        let mut nodes = Vec::new();
        let mut layouts = BTreeMap::new();
        for node in graph.graph.node_weights() {
            if !node.kind.is_schedulable() {
                continue;
            }
            if let Model::Parametrizer(declaration) = node.config.as_ref() {
                let layout = ParametrizerLayout::new(
                    declaration,
                    partitions.get(&declaration.name).copied(),
                    epochs.previous_partitions(&declaration.name),
                );
                layouts.insert(&declaration.name, layout);
            }
            nodes.push(GraphNode::new(
                node.node_ref(),
                &node.config,
                epochs.scheduled_units(node),
            ));
        }
        Self::of_nodes(nodes, layouts)
    }

    /// The plans of a graph as `scheduled` divides it into units.
    pub(crate) fn of_schedule(
        scheduled: &ScheduledDomain,
    ) -> error_stack::Result<Self, MemoryPlanningError> {
        let schedule = &scheduled.schedule;
        // While a changed input has yet to report its partitions, only the nodes that keep running
        // still name the layout they run in.
        let mut running = BTreeMap::new();
        for node in schedule.nodes.values() {
            if let Some(parametrization) = &node.resolved_parametrization
                && let (Some(parametrizer), Some(partitions)) =
                    (parametrization.parametrizer(), parametrization.partitions())
            {
                running.entry(parametrizer).or_insert(partitions);
            }
        }
        let mut nodes = Vec::new();
        let mut layouts = BTreeMap::new();
        for placed in scheduled.nodes() {
            if !placed.node.kind().is_schedulable() {
                continue;
            }
            if let Model::Parametrizer(declaration) = placed.node.config.as_ref() {
                let observed = schedule
                    .partition_topology
                    .parametrizers
                    .get(&declaration.name);
                let current = match (declaration.partitions.direct_layout(), observed) {
                    (Some(direct), _) => Some(direct),
                    (None, Some(observed)) => Some(observed.partitions()),
                    (None, None) => running.get(&declaration.name).copied(),
                };
                let transition = schedule.partition_transition_of(&declaration.name);
                let layout = ParametrizerLayout::new(
                    declaration,
                    current,
                    transition.map(|transition| transition.previous),
                );
                layouts.insert(&declaration.name, layout);
            }
            nodes.push(GraphNode::new(
                placed.node.identity(),
                &placed.node.config,
                placed.placement.units.keys().copied().collect(),
            ));
        }
        Self::of_nodes(nodes, layouts)
    }

    fn of_nodes<'graph>(
        mut nodes: Vec<GraphNode<'graph>>,
        layouts: BTreeMap<&'graph ParametrizerName, ParametrizerLayout<'graph>>,
    ) -> error_stack::Result<Self, MemoryPlanningError> {
        nodes.sort_unstable_by(|left, right| left.identity.cmp(&right.identity));
        let mut crowded = BTreeMap::new();
        for (parametrizer, layout) in &layouts {
            if let Some(shares) = layout.current
                && shares.exceeds_total()
            {
                let parametrizer = (*parametrizer).clone();
                let crowding = CrowdedParametrizer {
                    parametrizer: parametrizer.clone(),
                    partitions: shares.partitions().count(),
                    max_branches: shares.total(),
                };
                crowded.insert(parametrizer, crowding);
            }
        }
        let graph = GraphDeclarations::of(&nodes, layouts)?;
        let mut plans = BTreeMap::new();
        let mut everywhere = BTreeSet::new();
        for node in &nodes {
            if let Some(plan) = graph.plan_of(node)? {
                plans.insert(node.identity.clone(), plan);
            }
            if node.runs_everywhere() {
                everywhere.insert(node.identity.clone());
            }
        }
        Ok(Self {
            plans,
            everywhere,
            crowded,
        })
    }

    /// The plan of `node`, unless it holds nothing the calculation counts.
    pub(crate) fn plan(&self, node: &NodeRef) -> Option<&NodeMemoryPlan> {
        self.plans.get(node)
    }

    /// Whether every server that runs the domain runs the one unit of `node`, so each of them holds
    /// all that is planned for it.
    pub(crate) fn runs_everywhere(&self, node: &NodeRef) -> bool {
        self.everywhere.contains(node)
    }

    /// Every plan, in order of the nodes' identities.
    pub(crate) fn plans(&self) -> impl Iterator<Item = &NodeMemoryPlan> {
        self.plans.values()
    }

    /// Every parametrizer whose input has more partitions than its `MAX BRANCHES`, in order of
    /// their names.
    pub(crate) fn crowded(&self) -> impl Iterator<Item = &CrowdedParametrizer> {
        self.crowded.values()
    }

    /// What crowds `parametrizer`, when its input has more partitions than its `MAX BRANCHES`.
    pub(crate) fn crowding(&self, parametrizer: &ParametrizerName) -> Option<&CrowdedParametrizer> {
        self.crowded.get(parametrizer)
    }
}

/// One node of a graph: what its statement declares, and the units it is scheduled as.
struct GraphNode<'graph> {
    identity: NodeRef,
    model: &'graph Model,
    /// In order, each once. A node without any waits for its input to report its partitions.
    units: Vec<Unit>,
}

impl<'graph> GraphNode<'graph> {
    fn new(identity: NodeRef, model: &'graph Model, mut units: Vec<Unit>) -> Self {
        units.sort_unstable();
        units.dedup();
        Self {
            identity,
            model,
            units,
        }
    }

    /// Whether the node holds the same on every server that runs its domain: a listener takes input
    /// on each of them, and each of them loads the rows of a hash map.
    fn runs_everywhere(&self) -> bool {
        self.model.executes_on_every_cluster_node() || matches!(self.model, Model::Lookup(_))
    }
}

/// Which branches of a parametrizer one unit of a node serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServedBranches {
    /// The unit is one of the parametrizer's partitions and serves its branches.
    OfItsPartition,
    /// Instance `i` serves the branches of partition `i`.
    OfThePartitionItNumbers,
    /// Instance `i` reads the transport partitions dealt to it. Those are the ones of partition `i`
    /// where the parametrizer inherits its partitions. Otherwise they carry keys of any partition.
    OfTheTransportPartitionsItReads,
    /// Instance `i` of these serves every partition `p` with `p mod instances = i`.
    OfThePartitionsDealtToIt { instances: NonZeroU64 },
    /// Any of them can reach every unit.
    Any,
}

/// What one unit of a node collects the input of a relay for, each apart from the others.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CollectedFor {
    /// Each branch the unit serves. A processor runs apart for each of them.
    EachBranch,
    /// Each partition of the relay the unit reads, whatever branches it has.
    EachPartition,
    /// All the unit reads of the relay.
    TheUnit,
}

impl CollectedFor {
    /// How often a unit holds what it collects from a relay of `parametrizer`.
    fn held_per(self, parametrizer: Option<&ParametrizerName>) -> HeldPer {
        match (self, parametrizer) {
            (Self::EachPartition, Some(parametrizer)) => HeldPer::Partition {
                parametrizer: parametrizer.clone(),
            },
            (Self::EachBranch, _) => held_per(parametrizer),
            (Self::EachPartition, None) | (Self::TheUnit, _) => HeldPer::Unit,
        }
    }
}

/// How a parametrizer's `MAX BRANCHES` is divided among its partitions.
struct ParametrizerLayout<'graph> {
    declaration: &'graph CreateParametrizer,
    /// The shares of its partitions, once their number is known.
    current: Option<BranchShares>,
    /// The shares they had before their number changed, while keys still leave them.
    previous: Option<BranchShares>,
}

impl<'graph> ParametrizerLayout<'graph> {
    fn new(
        declaration: &'graph CreateParametrizer,
        current: Option<ResolvedParametrizerPartitions>,
        previous: Option<ResolvedParametrizerPartitions>,
    ) -> Self {
        let shares = |partitions| BranchShares::new(declaration.max_branches, partitions);
        Self {
            declaration,
            current: current.map(shares),
            previous: previous.map(shares),
        }
    }

    /// The most branches all of its partitions hold between them. Each of them holds at least one,
    /// so more partitions than `MAX BRANCHES` hold as many branches as there are partitions.
    fn total(&self) -> u64 {
        match self.current {
            Some(shares) => shares.effective_total().get(),
            None => self.declaration.max_branches.get(),
        }
    }

    /// What `share` finds in the current layout, or in the previous one for a unit only that one
    /// has. A unit neither has takes no new key, and no more than all branches can still wait there.
    fn share(&self, share: impl Fn(BranchShares) -> Option<NonZeroU64>) -> u64 {
        for shares in [self.current, self.previous].into_iter().flatten() {
            if let Some(found) = share(shares) {
                return found.get();
            }
        }
        self.total()
    }

    fn of_partition(&self, index: u64) -> u64 {
        match u32::try_from(index) {
            Ok(index) => self.share(|shares| shares.of_partition(index)),
            Err(_) => self.total(),
        }
    }

    /// The most branches `unit` of a node serves.
    fn served_by(&self, unit: Unit, served: ServedBranches) -> u64 {
        match (served, unit.kind()) {
            (ServedBranches::OfItsPartition, _) => self.share(|shares| shares.of_unit(unit)),
            (ServedBranches::OfThePartitionItNumbers, UnitKind::Instance(index)) => {
                self.of_partition(index)
            }
            (ServedBranches::OfTheTransportPartitionsItReads, UnitKind::Instance(index))
                if self.declaration.partitions.is_inherited() =>
            {
                self.of_partition(index)
            }
            (ServedBranches::OfThePartitionsDealtToIt { instances }, UnitKind::Instance(index)) => {
                match self.current {
                    Some(shares) => shares.of_instance(index, instances),
                    None => self.total(),
                }
            }
            (
                ServedBranches::Any
                | ServedBranches::OfThePartitionItNumbers
                | ServedBranches::OfTheTransportPartitionsItReads
                | ServedBranches::OfThePartitionsDealtToIt { instances: _ },
                _,
            ) => self.total(),
        }
    }

    /// How many partitions `unit` of a node reads, once their number is known.
    fn read_by(&self, unit: Unit, served: ServedBranches) -> Option<u64> {
        let shares = self.current?;
        let read = match (served, unit.kind()) {
            (ServedBranches::OfThePartitionsDealtToIt { instances }, UnitKind::Instance(index)) => {
                shares.partitions_of_instance(index, instances)
            }
            (ServedBranches::OfItsPartition | ServedBranches::OfThePartitionItNumbers, _) => 1,
            (
                ServedBranches::Any
                | ServedBranches::OfTheTransportPartitionsItReads
                | ServedBranches::OfThePartitionsDealtToIt { instances: _ },
                _,
            ) => u64::from(shares.partitions().count().get()),
        };
        Some(read)
    }
}

/// The batches the nodes of a graph write into one relay.
#[derive(Default)]
struct WrittenBatches {
    /// The largest size one of the writers declares for its batches.
    largest_bytes: u64,
    /// The first writer, in order of identity, that declares none.
    unlimited: Option<NodeRef>,
}

impl WrittenBatches {
    /// Adds what `writer` writes: batches of at most `size` bytes, or of any size.
    fn add(&mut self, writer: &NodeRef, size: Option<u64>) {
        match size {
            Some(bytes) => self.largest_bytes = self.largest_bytes.max(bytes),
            None if self.unlimited.is_none() => self.unlimited = Some(writer.clone()),
            None => {}
        }
    }

    /// The most one of the batches takes.
    fn limit(&self) -> HoldingLimit {
        match &self.unlimited {
            Some(writer) => HoldingLimit::Unlimited {
                known_bytes: self.largest_bytes,
                because: UnlimitedHolding::WrittenWithoutLimit {
                    writer: writer.clone(),
                },
            },
            None => HoldingLimit::Bytes(self.largest_bytes),
        }
    }
}

/// What the plan of a node needs of a relay it reads, writes or is.
struct RelayDeclaration<'graph> {
    parametrizer: Option<&'graph ParametrizerName>,
    written: WrittenBatches,
}

/// What the plan of one node needs of the others.
struct GraphDeclarations<'graph> {
    relays: BTreeMap<&'graph RelayName, RelayDeclaration<'graph>>,
    parametrizers: BTreeMap<&'graph ParametrizerName, ParametrizerLayout<'graph>>,
}

impl<'graph> GraphDeclarations<'graph> {
    /// Reads `nodes`, which are in order of their identities.
    fn of(
        nodes: &[GraphNode<'graph>],
        parametrizers: BTreeMap<&'graph ParametrizerName, ParametrizerLayout<'graph>>,
    ) -> error_stack::Result<Self, MemoryPlanningError> {
        let mut relays = BTreeMap::new();
        for node in nodes {
            if let Model::Relay(relay) = node.model {
                let declaration = RelayDeclaration {
                    parametrizer: relay.parametrization.parametrizer(),
                    written: WrittenBatches::default(),
                };
                relays.insert(&relay.name, declaration);
            }
        }
        for node in nodes {
            for write in &node.model.relay_access().writes {
                let size = Self::written_batch_bytes(node, write)?;
                let Some(relay) = relays.get_mut(write.relay) else {
                    return Err(Self::missing_relay(&node.identity, write.relay));
                };
                relay.written.add(&node.identity, size);
            }
        }
        Ok(Self {
            relays,
            parametrizers,
        })
    }

    /// The largest batch `write` puts into its relay, when a flush limits it. What no flush gathers
    /// goes out at once, as large as what caused it.
    fn written_batch_bytes(
        node: &GraphNode<'_>,
        write: &RelayWrite<'_>,
    ) -> error_stack::Result<Option<u64>, MemoryPlanningError> {
        match write.flush_policy {
            Some(FlushPolicy::Each {
                interval: _,
                max_batch_size,
            }) => declared_bytes(&node.identity, SizeClause::Flush, max_batch_size).map(Some),
            Some(FlushPolicy::Immediate) | None => Ok(None),
        }
    }

    fn missing_relay(node: &NodeRef, relay: &RelayName) -> Report<MemoryPlanningError> {
        Report::new(MemoryPlanningError::MissingReference {
            node: node.clone(),
            missing: NodeRef::new(ModelKind::Relay, relay),
        })
    }

    fn relay(
        &self,
        node: &NodeRef,
        relay: &RelayName,
    ) -> error_stack::Result<&RelayDeclaration<'graph>, MemoryPlanningError> {
        self.relays
            .get(relay)
            .ok_or_else(|| Self::missing_relay(node, relay))
    }

    /// One copy for each branch of the relays `outputs` lead to, and one for the routes that lead
    /// out of every branch.
    fn copies_of_routes(
        &self,
        node: &NodeRef,
        outputs: &ProcessorOutputs,
    ) -> error_stack::Result<RunningCopies, MemoryPlanningError> {
        let mut copies = RunningCopies::default();
        for relay in outputs.relays() {
            match self.relay(node, relay)?.parametrizer {
                Some(parametrizer) => {
                    copies.parametrizers.insert(parametrizer.clone());
                }
                None => copies.outside_branches = true,
            }
        }
        Ok(copies)
    }

    /// The memory plan of `node`, unless it is of a kind that holds nothing the plan counts.
    fn plan_of(
        &self,
        node: &GraphNode<'graph>,
    ) -> error_stack::Result<Option<NodeMemoryPlan>, MemoryPlanningError> {
        let Some(declaration) = self.declaration_of(node)? else {
            return Ok(None);
        };
        let units = self.units_of(node, &declaration)?;
        let NodeDeclaration {
            request,
            copies,
            holdings,
            served: _,
        } = declaration;
        let plan = NodeMemoryPlan::new(NodeMemoryPlanParts {
            node: node.identity.clone(),
            request,
            copies,
            holdings,
            units,
        })
        .change_context_lazy(|| MemoryPlanningError::Plan {
            node: node.identity.clone(),
        })?;
        Ok(Some(plan))
    }

    /// The layouts of `parametrizers`, by which `node` is planned.
    fn layouts_of<'plan>(
        &'plan self,
        node: &NodeRef,
        parametrizers: BTreeSet<&'plan ParametrizerName>,
    ) -> error_stack::Result<
        BTreeMap<&'plan ParametrizerName, &'plan ParametrizerLayout<'graph>>,
        MemoryPlanningError,
    > {
        let mut layouts = BTreeMap::new();
        for parametrizer in parametrizers {
            let Some(layout) = self.parametrizers.get(parametrizer) else {
                return Err(Report::new(MemoryPlanningError::MissingReference {
                    node: node.clone(),
                    missing: NodeRef::new(ModelKind::Parametrizer, parametrizer),
                }));
            };
            layouts.insert(parametrizer, layout);
        }
        Ok(layouts)
    }

    /// The units of `node`, neighbours that serve alike in one run.
    fn units_of(
        &self,
        node: &GraphNode<'graph>,
        declaration: &NodeDeclaration,
    ) -> error_stack::Result<PlannedUnits, MemoryPlanningError> {
        let by_branch = self.layouts_of(&node.identity, declaration.counted_by_branch())?;
        let by_partition = self.layouts_of(&node.identity, declaration.counted_by_partition())?;
        // Instances that share the partitions out between them already run, but what each of them
        // serves follows from how many partitions there are.
        let dealt = matches!(
            declaration.served,
            ServedBranches::OfThePartitionsDealtToIt { instances: _ }
        );
        let shares_unknown = by_branch.values().any(|layout| layout.current.is_none());
        let count_unknown = by_partition.values().any(|layout| layout.current.is_none());
        if node.units.is_empty() || count_unknown || (dealt && shares_unknown) {
            let mut branches = BTreeMap::new();
            for (parametrizer, layout) in by_branch {
                branches.insert(parametrizer.clone(), layout.total());
            }
            return Ok(PlannedUnits::AwaitingPartitions {
                units: NonZeroU64::new(node.units.len().arch_into()),
                branches,
            });
        }
        let mut runs: Vec<PlannedUnitRun> = Vec::new();
        let mut served = Vec::with_capacity(by_branch.len());
        let mut read = Vec::with_capacity(by_partition.len());
        for unit in &node.units {
            served.clear();
            for layout in by_branch.values() {
                served.push(layout.served_by(*unit, declaration.served));
            }
            read.clear();
            for layout in by_partition.values() {
                let partitions = layout
                    .read_by(*unit, declaration.served)
                    .verified("a plan by partitions nobody has counted yet returned above");
                read.push(partitions);
            }
            if let Some(run) = runs.last_mut()
                && run.branches.values().eq(&served)
                && run.partitions.values().eq(&read)
                && let Some(range) = run.range.followed_by(*unit)
            {
                run.range = range;
                continue;
            }
            let branch_names = by_branch.keys().copied().cloned();
            let partition_names = by_partition.keys().copied().cloned();
            runs.push(PlannedUnitRun {
                range: PlannedUnitRange::of(*unit),
                branches: branch_names.zip(served.iter().copied()).collect(),
                partitions: partition_names.zip(read.iter().copied()).collect(),
                servers: BTreeMap::new(),
            });
        }
        Ok(PlannedUnits::Scheduled { runs })
    }

    /// What the statement of `node` declares for its plan, unless the node is of a kind that holds
    /// nothing the plan counts. Each kind takes its statement apart by name, so a clause added to it
    /// is weighed here too.
    fn declaration_of(
        &self,
        node: &GraphNode<'graph>,
    ) -> error_stack::Result<Option<NodeDeclaration>, MemoryPlanningError> {
        let identity = &node.identity;
        let declaration = match node.model {
            Model::Relay(relay) => self.of_relay(identity, relay)?,
            Model::Ingestor(ingestor) => self.of_ingestor(identity, ingestor)?,
            Model::Reingestor(reingestor) => self.of_reingestor(identity, reingestor)?,
            Model::Junction(junction) => self.of_junction(identity, junction)?,
            Model::Deduplicator(deduplicator) => self.of_deduplicator(identity, deduplicator)?,
            Model::Reorderer(reorderer) => self.of_reorderer(identity, reorderer)?,
            Model::Correlator(correlator) => self.of_correlator(identity, correlator)?,
            Model::WindowProcessor(window) => self.of_window_processor(identity, window)?,
            Model::Inferencer(inferencer) => self.of_inferencer(identity, inferencer)?,
            Model::WasmProcessor(processor) => self.of_wasm_processor(identity, processor)?,
            Model::Generator(generator) => self.of_generator(identity, generator)?,
            Model::Emitter(emitter) => self.of_emitter(identity, emitter)?,
            Model::Lookup(lookup) => Self::of_lookup(lookup),
            Model::Parametrizer(_)
            | Model::Schema(_)
            | Model::WireJsonSchema(_)
            | Model::WireCborSchema(_)
            | Model::WireAvroSchema(_)
            | Model::Codec(_)
            | Model::ClientKafka(_)
            | Model::ClientPulsar(_)
            | Model::ClientSentry(_)
            | Model::ClientOtel(_)
            | Model::ClientPrometheus(_)
            | Model::ClientMqtt(_)
            | Model::ClientNats(_)
            | Model::ClientRabbitMq(_)
            | Model::ClientZeroMq(_)
            | Model::ClientSqs(_)
            | Model::ClientSyslog(_)
            | Model::ClientS3(_)
            | Model::ClientGcs(_)
            | Model::ClientAzureBlob(_)
            | Model::ClientIcebergRest(_)
            | Model::ClientHttp(_)
            | Model::ClientClickHouse(_)
            | Model::ClientBigQuery(_)
            | Model::ClientElasticsearch(_)
            | Model::ClientRedis(_)
            | Model::ClientPostgres(_)
            | Model::ClientMySql(_)
            | Model::ClientMongoDb(_)
            | Model::ClientSnowflake(_)
            | Model::ClientWebsockets(_)
            | Model::Vhost(_)
            | Model::Endpoint(_)
            | Model::SignalingProtocol(_)
            | Model::Placement(_)
            | Model::Udf(_) => return Ok(None),
        };
        Ok(Some(declaration))
    }

    fn of_relay(
        &self,
        node: &NodeRef,
        relay: &CreateRelay,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateRelay {
            labels: _,
            memory_request,
            name,
            schema: _,
            buffer,
            parametrization,
            materialized_state,
        } = relay;
        let capacity = NonZeroU64::try_from(*buffer)
            .assured("no supported target counts further than 64 bits");
        let parametrizer = parametrization.parametrizer();
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add(
            PlannedHoldingKind::RelayBatches { capacity },
            held_per(parametrizer),
            self.relay(node, name)?.written.limit(),
        );
        if materialized_state.is_some() {
            holdings.add(
                PlannedHoldingKind::MaterializedRow,
                held_per(parametrizer),
                without_limit(UnlimitedHolding::NoLimitToDeclare),
            );
        }
        Ok(NodeDeclaration {
            request: *memory_request,
            copies: copies_of(parametrizer),
            holdings: holdings.held,
            served: ServedBranches::OfItsPartition,
        })
    }

    fn of_ingestor(
        &self,
        node: &NodeRef,
        ingestor: &CreateIngestor,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateIngestor {
            labels: _,
            memory_request,
            name: _,
            output_routes,
            input,
            timestamp_source: _,
            filter_where: _,
            error_arms: _,
        } = ingestor;
        let mut holdings = NodeHoldings::of(self, node);
        match input.quiesce() {
            IngestQuiesceMode::Buffer {
                max_size,
                overflow: _,
            }
            | IngestQuiesceMode::EndpointBuffer {
                max_size,
                response: _,
            } => {
                let bytes = declared_bytes(node, SizeClause::PausedInput, max_size)?;
                holdings.add(
                    PlannedHoldingKind::PausedInput,
                    HeldPer::Unit,
                    HoldingLimit::Bytes(bytes),
                );
            }
            IngestQuiesceMode::Suspend
            | IngestQuiesceMode::Drop
            | IngestQuiesceMode::Reject { retry_after: _ } => {}
        }
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        let served = match input.instances() {
            Some(IngestorInstances::PerTransportPartition) => {
                ServedBranches::OfTheTransportPartitionsItReads
            }
            Some(IngestorInstances::Count(_)) | None => ServedBranches::Any,
        };
        Ok(NodeDeclaration {
            request: *memory_request,
            copies: self.copies_of_routes(node, output_routes)?,
            holdings: holdings.held,
            served,
        })
    }

    fn of_reingestor(
        &self,
        node: &NodeRef,
        reingestor: &CreateReingestor,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateReingestor {
            labels: _,
            memory_request,
            name: _,
            from,
            output_routes,
            mode: _,
            materialized_state: _,
            filter_where: _,
            error_arms: _,
        } = reingestor;
        // Each input relay has a task that gathers what it sends along a route, and the route's
        // entry to its relay gathers what those tasks hand it.
        let input_relays: u64 = from.from.len().arch_into();
        let buffers = NonZeroU64::MIN
            .checked_add(input_relays)
            .assured("a statement names fewer relays than 64 bits count");
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, CollectedFor::TheUnit)?;
        holdings.add_routes(output_routes, buffers)?;
        Ok(NodeDeclaration {
            request: *memory_request,
            copies: self.copies_of_routes(node, output_routes)?,
            holdings: holdings.held,
            served: ServedBranches::Any,
        })
    }

    fn of_junction(
        &self,
        node: &NodeRef,
        junction: &CreateJunction,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateJunction {
            labels: _,
            memory_request,
            name: _,
            from,
            output_routes,
            parametrized_by,
            mode: _,
            filter_where: _,
            materialized_state,
            error_arms: _,
        } = junction;
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, CollectedFor::EachBranch)?;
        holdings.add_waiting_input(&[from], materialized_state, parametrized_by)?;
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(*memory_request, parametrized_by))
    }

    fn of_deduplicator(
        &self,
        node: &NodeRef,
        deduplicator: &CreateDeduplicator,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateDeduplicator {
            labels: _,
            memory_request,
            name: _,
            from,
            output_routes,
            parametrized_by,
            deduplicate_on: _,
            max_time: _,
            mode: _,
            filter_where: _,
            materialized_state,
            error_arms: _,
        } = deduplicator;
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, CollectedFor::EachBranch)?;
        holdings.add_waiting_input(&[from], materialized_state, parametrized_by)?;
        holdings.add(
            PlannedHoldingKind::RememberedKeys,
            held_per(parametrized_by.parametrizer()),
            without_limit(UnlimitedHolding::NoLimitToDeclare),
        );
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(*memory_request, parametrized_by))
    }

    /// The rows a reorderer holds back wait in the buffers of its routes, and the flush of a route
    /// releases them. It keeps one set of their keys beside them for all of its routes.
    fn of_reorderer(
        &self,
        node: &NodeRef,
        reorderer: &CreateReorderer,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateReorderer {
            labels: _,
            memory_request,
            name: _,
            from,
            output_routes,
            parametrized_by,
            order_by: _,
            max_time: _,
            mode: _,
            filter_where: _,
            materialized_state,
            error_arms: _,
        } = reorderer;
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, CollectedFor::EachBranch)?;
        holdings.add_waiting_input(&[from], materialized_state, parametrized_by)?;
        holdings.add(
            PlannedHoldingKind::OrderingKeys,
            held_per(parametrized_by.parametrizer()),
            without_limit(UnlimitedHolding::NoLimitToDeclare),
        );
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(*memory_request, parametrized_by))
    }

    fn of_correlator(
        &self,
        node: &NodeRef,
        correlator: &CreateCorrelator,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateCorrelator {
            labels: _,
            memory_request,
            name: _,
            left,
            right,
            output_routes,
            parametrized_by,
            correlate_by: _,
            match_policy: _,
            max_time: _,
            timeout_policy: _,
            mode: _,
            filter_where: _,
            materialized_state,
            error_arms: _,
        } = correlator;
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(left, CollectedFor::EachBranch)?;
        holdings.add_inputs(right, CollectedFor::EachBranch)?;
        holdings.add_waiting_input(&[left, right], materialized_state, parametrized_by)?;
        holdings.add(
            PlannedHoldingKind::WaitingRecords,
            held_per(parametrized_by.parametrizer()),
            without_limit(UnlimitedHolding::NoLimitToDeclare),
        );
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(*memory_request, parametrized_by))
    }

    fn of_window_processor(
        &self,
        node: &NodeRef,
        window: &CreateWindowProcessor,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateWindowProcessor {
            labels: _,
            memory_request,
            name: _,
            from,
            output_routes,
            parametrized_by,
            width: _,
            step: _,
            state_limit,
            mode: _,
            filter_where: _,
            materialized_state,
            error_arms: _,
        } = window;
        let limit = match state_limit {
            WindowStateLimit::MaxBytes(bytes) => HoldingLimit::Bytes(bytes.get()),
            WindowStateLimit::Unbounded => without_limit(UnlimitedHolding::WithoutMaxStateSize),
        };
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, CollectedFor::EachBranch)?;
        holdings.add_waiting_input(&[from], materialized_state, parametrized_by)?;
        holdings.add(
            PlannedHoldingKind::WindowState,
            held_per(parametrized_by.parametrizer()),
            limit,
        );
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(*memory_request, parametrized_by))
    }

    fn of_inferencer(
        &self,
        node: &NodeRef,
        inferencer: &CreateInferencer,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateInferencer {
            labels: _,
            name: _,
            from,
            output_routes,
            parametrized_by,
            resource: _,
            resource_version: _,
            file: _,
            working_memory: _,
            inputs: _,
            state,
            output_schema: _,
            mode: _,
            filter_where: _,
            materialized_state,
            error_arms: _,
        } = inferencer;
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, CollectedFor::EachBranch)?;
        holdings.add_waiting_input(&[from], materialized_state, parametrized_by)?;
        if state.is_some() {
            holdings.add(
                PlannedHoldingKind::CarriedState,
                held_per(parametrized_by.parametrizer()),
                HoldingLimit::Bytes(InferencerStatePlan::bytes_from_validated(state.as_ref())),
            );
        }
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(None, parametrized_by))
    }

    fn of_wasm_processor(
        &self,
        node: &NodeRef,
        processor: &CreateWasmProcessor,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateWasmProcessor {
            labels: _,
            memory_request,
            name: _,
            from,
            output_routes,
            parametrized_by,
            resource: _,
            resource_version: _,
            file: _,
            limits,
            rejected_state_policy: _,
            mode: _,
            filter_where: _,
            materialized_state,
            error_arms: _,
        } = processor;
        let WasmProcessorLimits {
            max_fuel: _,
            max_memory_bytes,
            max_table_elements,
        } = limits;
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, CollectedFor::EachBranch)?;
        holdings.add_waiting_input(&[from], materialized_state, parametrized_by)?;
        let per = held_per(parametrized_by.parametrizer());
        // The guest names each row it is done with, whenever it likes. A batch stays as long as one
        // of its rows waits for that.
        holdings.add(
            PlannedHoldingKind::UndecidedInput,
            per.clone(),
            without_limit(UnlimitedHolding::NoLimitToDeclare),
        );
        holdings.add(
            PlannedHoldingKind::GuestMemory,
            per.clone(),
            HoldingLimit::Bytes(max_memory_bytes.get()),
        );
        if *max_table_elements > 0 {
            holdings.add(
                PlannedHoldingKind::GuestTables {
                    elements: *max_table_elements,
                },
                per.clone(),
                HoldingLimit::Bytes(nervix_wasm::TABLE_SLOT_BYTES.arch_into()),
            );
        }
        // The guest returns a save out of its own memory, so none is larger than that.
        holdings.add(
            PlannedHoldingKind::GuestSaves { saves: GUEST_SAVES },
            per,
            HoldingLimit::Bytes(max_memory_bytes.get()),
        );
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(*memory_request, parametrized_by))
    }

    fn of_generator(
        &self,
        node: &NodeRef,
        generator: &CreateGenerator,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateGenerator {
            labels: _,
            memory_request,
            name: _,
            materialized_relay: _,
            parametrized_by,
            each: _,
            output_routes,
        } = generator;
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_routes(output_routes, NonZeroU64::MIN)?;
        Ok(holdings.of_processor(*memory_request, parametrized_by))
    }

    fn of_emitter(
        &self,
        node: &NodeRef,
        emitter: &CreateEmitter,
    ) -> error_stack::Result<NodeDeclaration, MemoryPlanningError> {
        let CreateEmitter {
            labels: _,
            memory_request,
            name: _,
            from,
            instances,
            body: _,
            envelope: _,
            connector: _,
            batch: _,
            flush_policy,
            error_arms,
            mode: _,
            construction: _,
            materialized_state,
        } = emitter;
        // An instance reads each partition dealt to it apart from the others, and so it collects
        // them. The only instance reads all of a relay at once, and one for each partition reads
        // just that.
        let (served, collected) = match instances {
            EmitterInstances::PerPartition => (
                ServedBranches::OfThePartitionItNumbers,
                CollectedFor::TheUnit,
            ),
            EmitterInstances::Count(instances) if instances.get() > 1 => (
                ServedBranches::OfThePartitionsDealtToIt {
                    instances: *instances,
                },
                CollectedFor::EachPartition,
            ),
            EmitterInstances::Count(_) => (ServedBranches::Any, CollectedFor::TheUnit),
        };
        let mut holdings = NodeHoldings::of(self, node);
        holdings.add_inputs(from, collected)?;
        let limit = holdings.flush_limit(flush_policy)?;
        holdings.add(PlannedHoldingKind::Emission, HeldPer::Unit, limit.clone());
        // An arm reads the row a record was made from, and the state it was made with. The records
        // hold neither, so the emitter keeps them until the records are sent.
        let records_lack_their_origin =
            EmitterExecutionPlan::constructs_output(emitter) || !materialized_state.is_empty();
        if records_lack_their_origin && error_arms.read_rows() {
            holdings.add(
                PlannedHoldingKind::EmittedRows,
                HeldPer::Unit,
                limit.clone(),
            );
        }
        holdings.add_error_arms(error_arms, &limit)?;
        Ok(NodeDeclaration {
            request: *memory_request,
            copies: copies_of(None),
            holdings: holdings.held,
            served,
        })
    }

    /// Every server that runs the domain loads the rows of a hash map from its resource. The
    /// statement limits neither their number nor their size, and no request replaces the figure.
    fn of_lookup(lookup: &CreateLookup) -> NodeDeclaration {
        let CreateLookup {
            labels: _,
            name: _,
            key_field: _,
            resource: _,
            resource_version: _,
            path: _,
            decode_using_codec: _,
        } = lookup;
        NodeDeclaration {
            request: None,
            copies: copies_of(None),
            holdings: vec![PlannedHolding {
                kind: PlannedHoldingKind::HashMapRows,
                per: HeldPer::Unit,
                limit: without_limit(UnlimitedHolding::NoLimitToDeclare),
            }],
            served: ServedBranches::Any,
        }
    }
}

/// What a node's statement declares for its plan.
struct NodeDeclaration {
    request: Option<MemoryRequest>,
    copies: RunningCopies,
    holdings: Vec<PlannedHolding>,
    served: ServedBranches,
}

impl NodeDeclaration {
    /// The parametrizers whose branches the node's figures depend on, in order.
    fn counted_by_branch(&self) -> BTreeSet<&ParametrizerName> {
        let mut parametrizers = self.copies.parametrizers.iter().collect::<BTreeSet<_>>();
        for holding in &self.holdings {
            if let HeldPer::Branch { parametrizer } = &holding.per {
                parametrizers.insert(parametrizer);
            }
        }
        parametrizers
    }

    /// The parametrizers whose partitions they depend on, in order.
    fn counted_by_partition(&self) -> BTreeSet<&ParametrizerName> {
        let mut parametrizers = BTreeSet::new();
        for holding in &self.holdings {
            if let HeldPer::Partition { parametrizer } = &holding.per {
                parametrizers.insert(parametrizer);
            }
        }
        parametrizers
    }
}

/// What one node holds, added up clause by clause in the order a batch passes them.
struct NodeHoldings<'a, 'graph> {
    graph: &'a GraphDeclarations<'graph>,
    node: &'a NodeRef,
    held: Vec<PlannedHolding>,
}

impl<'a, 'graph> NodeHoldings<'a, 'graph> {
    fn of(graph: &'a GraphDeclarations<'graph>, node: &'a NodeRef) -> Self {
        Self {
            graph,
            node,
            held: Vec::new(),
        }
    }

    fn add(&mut self, kind: PlannedHoldingKind, per: HeldPer, limit: HoldingLimit) {
        self.held.push(PlannedHolding { kind, per, limit });
    }

    /// Adds what `inputs` collect until the node takes it: one buffer of each relay for whatever a
    /// unit `collected` it for. Without `COLLECT FOR` the node takes every batch as it comes.
    fn add_inputs(
        &mut self,
        inputs: &ProcessorInputs,
        collected: CollectedFor,
    ) -> error_stack::Result<(), MemoryPlanningError> {
        let ProcessorInputs {
            from,
            r#where: _,
            collect_policy,
        } = inputs;
        let Some(InputCollectPolicy {
            collect_for: _,
            max_batch_size,
        }) = collect_policy
        else {
            return Ok(());
        };
        let limit = match max_batch_size {
            Some(size) => {
                HoldingLimit::Bytes(declared_bytes(self.node, SizeClause::Collect, size)?)
            }
            None => without_limit(UnlimitedHolding::CollectWithoutMaxBatchSize),
        };
        for relay in from {
            let parametrizer = self.graph.relay(self.node, relay)?.parametrizer;
            self.add(
                PlannedHoldingKind::CollectedInput {
                    relay: relay.clone(),
                },
                collected.held_per(parametrizer),
                limit.clone(),
            );
        }
        Ok(())
    }

    /// Adds the one batch a processor branch holds while it waits for a `REQUIRED WAIT` state.
    /// Once a batch parks, the branch stops reading further input until its state arrives, so it
    /// holds at most one batch from whichever input produces the largest one.
    fn add_waiting_input(
        &mut self,
        inputs: &[&ProcessorInputs],
        dependencies: &[MaterializedStateDependency],
        parametrized_by: &NodeParametrization,
    ) -> error_stack::Result<(), MemoryPlanningError> {
        let waits = dependencies
            .iter()
            .any(|dependency| match &dependency.policy {
                MaterializedStatePolicy::RequiredWait => true,
                MaterializedStatePolicy::RequiredSkip | MaterializedStatePolicy::Default(_) => {
                    false
                }
            });
        if !waits {
            return Ok(());
        }
        let mut largest_bytes = 0u64;
        let mut unlimited = None::<UnlimitedHolding>;
        let mut include = |limit: HoldingLimit| match limit {
            HoldingLimit::Bytes(bytes) => largest_bytes = largest_bytes.max(bytes),
            HoldingLimit::Unlimited {
                known_bytes,
                because,
            } => {
                largest_bytes = largest_bytes.max(known_bytes);
                if unlimited.is_none() {
                    unlimited = Some(because);
                }
            }
        };
        for input in inputs {
            let ProcessorInputs {
                from,
                r#where: _,
                collect_policy,
            } = input;
            match collect_policy {
                Some(InputCollectPolicy {
                    collect_for: _,
                    max_batch_size: Some(size),
                }) => include(HoldingLimit::Bytes(declared_bytes(
                    self.node,
                    SizeClause::Collect,
                    size,
                )?)),
                Some(InputCollectPolicy {
                    collect_for: _,
                    max_batch_size: None,
                }) => include(without_limit(UnlimitedHolding::CollectWithoutMaxBatchSize)),
                None => {
                    for relay in from {
                        include(self.graph.relay(self.node, relay)?.written.limit());
                    }
                }
            }
        }
        let limit = match unlimited {
            Some(because) => HoldingLimit::Unlimited {
                known_bytes: largest_bytes,
                because,
            },
            None => HoldingLimit::Bytes(largest_bytes),
        };
        self.add(
            PlannedHoldingKind::WaitingInput,
            held_per(parametrized_by.parametrizer()),
            limit,
        );
        Ok(())
    }

    /// Adds what the routes hold until their flush: `buffers` buffers for each branch of the relay a
    /// route leads to, and what its error arms gather. A route without a flush policy passes on what
    /// its node hands it, its errors included, and holds nothing.
    fn add_routes(
        &mut self,
        outputs: &ProcessorOutputs,
        buffers: NonZeroU64,
    ) -> error_stack::Result<(), MemoryPlanningError> {
        let ProcessorOutputs { routes } = outputs;
        for route in routes {
            let ProcessorOutput {
                relay,
                construction: _,
                flush_policy,
                error_arms,
                parametrization: _,
            } = route;
            let Some(flush_policy) = flush_policy else {
                continue;
            };
            let limit = self.flush_limit(flush_policy)?;
            let parametrizer = self.graph.relay(self.node, relay)?.parametrizer;
            self.add(
                PlannedHoldingKind::RouteOutput {
                    relay: relay.clone(),
                    buffers,
                },
                held_per(parametrizer),
                limit.clone(),
            );
            self.add_error_arms(error_arms, &limit)?;
        }
        Ok(())
    }

    /// Adds what `error_arms` gather until the flush that `limit` belongs to sends it: a buffer of
    /// its own for each `SEND TO` the arms write and each branch of the relay it names. The arms a
    /// node writes before its routes gather nothing, since they send at once.
    fn add_error_arms(
        &mut self,
        error_arms: &ErrorArms,
        limit: &HoldingLimit,
    ) -> error_stack::Result<(), MemoryPlanningError> {
        let mut buffers_by_relay = BTreeMap::new();
        for relay in error_arms.sends() {
            let buffers = match buffers_by_relay.get(relay) {
                Some(counted) => NonZeroU64::checked_add(*counted, 1)
                    .assured("a statement writes fewer actions than 64 bits count"),
                None => NonZeroU64::MIN,
            };
            buffers_by_relay.insert(relay, buffers);
        }
        for (relay, buffers) in buffers_by_relay {
            let parametrizer = self.graph.relay(self.node, relay)?.parametrizer;
            self.add(
                PlannedHoldingKind::ErrorOutput {
                    relay: relay.clone(),
                    buffers,
                },
                held_per(parametrizer),
                limit.clone(),
            );
        }
        Ok(())
    }

    /// The most `flush_policy` lets a buffer gather.
    fn flush_limit(
        &self,
        flush_policy: &FlushPolicy,
    ) -> error_stack::Result<HoldingLimit, MemoryPlanningError> {
        match flush_policy {
            FlushPolicy::Each {
                interval: _,
                max_batch_size,
            } => {
                let bytes = declared_bytes(self.node, SizeClause::Flush, max_batch_size)?;
                Ok(HoldingLimit::Bytes(bytes))
            }
            FlushPolicy::Immediate => Ok(without_limit(UnlimitedHolding::FlushImmediate)),
        }
    }

    /// The declaration of a node that runs once for each branch of its own parametrizer.
    fn of_processor(
        self,
        request: Option<MemoryRequest>,
        parametrized_by: &NodeParametrization,
    ) -> NodeDeclaration {
        NodeDeclaration {
            request,
            copies: copies_of(parametrized_by.parametrizer()),
            holdings: self.held,
            served: ServedBranches::OfItsPartition,
        }
    }
}

/// One copy for each branch of `parametrizer`, or the only one of a node without a parametrizer.
fn copies_of(parametrizer: Option<&ParametrizerName>) -> RunningCopies {
    RunningCopies {
        parametrizers: parametrizer.into_iter().cloned().collect(),
        outside_branches: parametrizer.is_none(),
    }
}

/// Held once for each branch of `parametrizer`, or once where there are no branches.
fn held_per(parametrizer: Option<&ParametrizerName>) -> HeldPer {
    match parametrizer {
        Some(parametrizer) => HeldPer::Branch {
            parametrizer: parametrizer.clone(),
        },
        None => HeldPer::Unit,
    }
}

/// The limit of something no declared size bounds at all.
fn without_limit(because: UnlimitedHolding) -> HoldingLimit {
    HoldingLimit::Unlimited {
        known_bytes: 0,
        because,
    }
}

/// The bytes `text` declares as the size of `clause`.
fn declared_bytes(
    node: &NodeRef,
    clause: SizeClause,
    text: &str,
) -> error_stack::Result<u64, MemoryPlanningError> {
    match text.parse::<ubyte::ByteUnit>() {
        Ok(size) => Ok(size.as_u64()),
        Err(refusal) => Err(Report::new(MemoryPlanningError::UnreadableSize {
            node: node.clone(),
            clause,
            text: text.to_string(),
            refusal,
        })),
    }
}

#[cfg(test)]
mod tests;
