//! Correspondence and indivisible groups of exact execution units.
//!
//! Layer: decisions.
//! - **Owns.** Declared and current unit layouts, direct-hop classes and correspondence, and hard
//!   unit components.
//! - **Depends on.** The validated graph and vocabulary identities.
//! - **Must not know.** Runtime state, transport, tasks or locks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::{NonZeroU16, NonZeroU64},
};

use arch_into::ArchInto as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    IngestorInstances, Model, ModelKind, NodeUnitRef, ParametrizerName, ParametrizerPartitions,
    PlacedNode, PlacementPolicy, RelayName, ResolvedParametrization, Unit, UnitKind,
};
use petgraph::unionfind::UnionFind;

use super::{
    emitter_units::EmitterUnits,
    graph::{ActiveGraph, ActiveNode},
    ingestor_units::IngestorUnits,
    placement::EffectivePlacementPlan,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HopClass {
    Identity,
    Fiber,
    SingleMany,
    DataDependent,
}

impl HopClass {
    pub fn permits(self, policy: PlacementPolicy) -> bool {
        match policy {
            PlacementPolicy::Neutral => true,
            PlacementPolicy::RequireColocation | PlacementPolicy::PreferColocation => {
                matches!(self, Self::Identity | Self::Fiber)
            }
            PlacementPolicy::SuggestSeparation => self != Self::DataDependent,
        }
    }

    /// The class of the hop from `left` to `right`, from their declarations alone: the units an
    /// observed count gives either node never change it, so a rule validated at commit stays valid
    /// when the count is observed or changes.
    fn between(left: &ActiveNode, right: &ActiveNode) -> Self {
        let reads = |relays: &[RelayName], relay: &ActiveNode| {
            relay.kind == ModelKind::Relay
                && relays
                    .iter()
                    .any(|name| name.as_str() == relay.identifier.as_str())
        };
        // An intake's instances follow the partitions of the relays it constructs keys for, and an
        // emitter's per-partition instances the partitions of every relay it reads.
        let intake_follows_partitions = matches!(
            &left.ingestor_units,
            Some(IngestorUnits::PerTransportPartition { relays, .. }) if reads(relays, right)
        );
        let emission_follows_partitions = matches!(
            &right.emitter_units,
            Some(EmitterUnits::PerPartition { relays, .. }) if reads(relays, left)
        );
        let follows_partitions = intake_follows_partitions || emission_follows_partitions;
        let one_parametrizer = UnitLayout::divides_by_partitions(left.kind)
            && UnitLayout::divides_by_partitions(right.kind)
            && matches!(
                (&left.resolved_parametrization, &right.resolved_parametrization),
                (Some(left_key), Some(right_key)) if left_key.same_key_as(right_key)
            );
        match (left.declared_units, right.declared_units) {
            (DeclaredUnits::One, DeclaredUnits::One) => Self::Identity,
            _ if follows_partitions => Self::Identity,
            (_, DeclaredUnits::Several)
                if matches!(left.kind, ModelKind::Ingestor | ModelKind::Reingestor) =>
            {
                Self::DataDependent
            }
            // A relay maps each partition to one emitter unit by declaration: every partition to a
            // single emitter, and partition `p` to instance `p mod n` of an emitter with `n`.
            _ if left.kind == ModelKind::Relay && right.kind == ModelKind::Emitter => Self::Fiber,
            (DeclaredUnits::Several, DeclaredUnits::Several) if one_parametrizer => Self::Identity,
            (DeclaredUnits::One, DeclaredUnits::Several)
            | (DeclaredUnits::Several, DeclaredUnits::One) => Self::SingleMany,
            (DeclaredUnits::Several, DeclaredUnits::Several) => Self::DataDependent,
        }
    }
}

impl fmt::Display for HopClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Identity => "identity",
            Self::Fiber => "fiber",
            Self::SingleMany => "single↔many",
            Self::DataDependent => "data-dependent",
        })
    }
}

/// A compact projection of a validated node, without allocating its units for every hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::registry) enum UnitLayout {
    AwaitingTopology,
    Single,
    Partitions(NonZeroU16),
    Instances(NonZeroU64),
}

impl UnitLayout {
    /// Whether a parametrizer's partitions divide a node of `kind` into units.
    pub fn divides_by_partitions(kind: ModelKind) -> bool {
        matches!(
            kind,
            ModelKind::Parametrizer
                | ModelKind::Relay
                | ModelKind::Junction
                | ModelKind::Deduplicator
                | ModelKind::Reorderer
                | ModelKind::WindowProcessor
                | ModelKind::Correlator
                | ModelKind::Inferencer
                | ModelKind::WasmProcessor
                | ModelKind::Generator
        )
    }

    pub fn of(node: &ActiveNode) -> Self {
        if let Some(instancing) = &node.ingestor_units {
            return instancing.unit_layout();
        }
        if let Some(instancing) = &node.emitter_units {
            return instancing.unit_layout();
        }
        if Self::divides_by_partitions(node.kind)
            && node
                .resolved_parametrization
                .as_ref()
                .is_some_and(|branch| branch.is_awaiting_topology())
        {
            return Self::AwaitingTopology;
        }
        if Self::divides_by_partitions(node.kind)
            && let Some(partitions) = node
                .resolved_parametrization
                .as_ref()
                .and_then(|parametrization| parametrization.partitions())
            && partitions.count().get() > 1
        {
            return Self::Partitions(partitions.count());
        }
        Self::Single
    }

    fn count(self) -> u64 {
        match self {
            Self::AwaitingTopology => 0,
            Self::Single => 1,
            Self::Partitions(count) => u64::from(count.get()),
            Self::Instances(count) => count.get(),
        }
    }
    fn unit(self, index: u64) -> Unit {
        match self {
            Self::AwaitingTopology => unreachable!("an awaiting layout has no unit ordinals"),
            Self::Single => Unit::SINGLE,
            Self::Partitions(_) => Unit::partition(
                u32::try_from(index).verified("a partition ordinal is below its u16 count"),
            ),
            Self::Instances(_) => Unit::try_instance(index)
                .verified("the instancing decision validated its allocation layout"),
        }
    }
    pub fn units(self) -> impl Iterator<Item = Unit> {
        (0..self.count()).map(move |index| self.unit(index))
    }
    pub fn contains(self, unit: Unit) -> bool {
        self.ordinal(unit).is_some()
    }
    fn ordinal(self, unit: Unit) -> Option<u64> {
        let index = match (self, unit.kind()) {
            (Self::Single, UnitKind::Single) => 0,
            (Self::Partitions(_), UnitKind::Partition(index)) => u64::from(index),
            (Self::Instances(_), UnitKind::Instance(index)) => index,
            _ => return None,
        };
        (index < self.count()).then_some(index)
    }
}

/// How many units a node's declarations give it under every partition count they allow. Hop
/// classes follow it rather than the units a node has now, so observing an inherited
/// parametrizer's count, or a change to it, never changes a class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::registry) enum DeclaredUnits {
    /// One unit under every count: unparametrized work, a parametrizer that declares one partition
    /// and its graph nodes, a reingestor, a lookup, and an ingestor or emitter of one instance.
    One,
    /// More than one unit under some count: a parametrizer that declares several partitions or
    /// inherits its count and its graph nodes, a declared instance count above one, and instances
    /// that follow such a parametrizer's partitions.
    Several,
}

/// What a node's own declarations say about its units, before any count is observed.
pub(in crate::registry) struct UnitDeclarations<'a> {
    pub kind: ModelKind,
    pub parametrization: Option<&'a ResolvedParametrization>,
    pub ingestor_units: Option<&'a IngestorUnits>,
    pub emitter_units: Option<&'a EmitterUnits>,
}

impl UnitDeclarations<'_> {
    /// The parametrizer whose partition declaration decides how many units the node has: the one
    /// that divides a relay, processor, generator or parametrizer, the one an ingestor's
    /// `INSTANCES PER TRANSPORT PARTITION` constructs keys for, and the one an emitter's
    /// `INSTANCES PER PARTITION` follows.
    pub fn parametrizer(&self) -> Option<&ParametrizerName> {
        match (self.ingestor_units, self.emitter_units) {
            (Some(IngestorUnits::PerTransportPartition { parametrizers, .. }), _) => {
                parametrizers.first()
            }
            (_, Some(EmitterUnits::PerPartition { parametrizer, .. })) => Some(parametrizer),
            (None, None) if UnitLayout::divides_by_partitions(self.kind) => self
                .parametrization
                .and_then(ResolvedParametrization::parametrizer),
            (Some(IngestorUnits::Single | IngestorUnits::Instances(_)), _)
            | (_, Some(EmitterUnits::Single | EmitterUnits::Instances(_)))
            | (None, None) => None,
        }
    }

    /// The node's declared units, `partitions` being the declaration of the parametrizer
    /// [`Self::parametrizer`] names.
    pub fn declared_units(&self, partitions: Option<ParametrizerPartitions>) -> DeclaredUnits {
        let several_partitions = partitions.is_some_and(|declaration| {
            declaration
                .declared_count()
                .is_none_or(|count| count.get() > 1)
        });
        let several = match (self.ingestor_units, self.emitter_units) {
            (Some(IngestorUnits::Instances(count)), _)
            | (_, Some(EmitterUnits::Instances(count))) => count.get() > 1,
            (Some(IngestorUnits::Single), _) | (_, Some(EmitterUnits::Single)) => false,
            (Some(IngestorUnits::PerTransportPartition { .. }), _)
            | (_, Some(EmitterUnits::PerPartition { .. }))
            | (None, None) => several_partitions,
        };
        if several {
            DeclaredUnits::Several
        } else {
            DeclaredUnits::One
        }
    }
}

/// A declared mapping, retained once per hop. Partner iteration allocates no edge table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::registry) struct UnitCorrespondence {
    pub class: HopClass,
    left: UnitLayout,
    right: UnitLayout,
}

impl UnitCorrespondence {
    /// The class of the hop from `left` to `right`, with the units each side has now, whose
    /// partners the class maps.
    pub fn decide(left: &ActiveNode, right: &ActiveNode) -> Self {
        Self {
            class: HopClass::between(left, right),
            left: UnitLayout::of(left),
            right: UnitLayout::of(right),
        }
    }

    /// Whether a side of the hop awaits its topology, and so has no unit to bind yet.
    pub fn awaits_topology(self) -> bool {
        self.left == UnitLayout::AwaitingTopology || self.right == UnitLayout::AwaitingTopology
    }

    /// The units on the other side that correspond to this exact unit.
    pub fn partners(self, from_left: bool, unit: Unit) -> impl Iterator<Item = Unit> {
        let (own, other) = if from_left {
            (self.left, self.right)
        } else {
            (self.right, self.left)
        };
        let (start, end, stride) = match own.ordinal(unit) {
            None => (0, 0, 1),
            Some(index) => match self.class {
                HopClass::Identity => (
                    index,
                    index
                        .checked_add(1)
                        .verified("a validated unit ordinal leaves room for its exclusive end")
                        .min(other.count()),
                    1,
                ),
                HopClass::Fiber if from_left => {
                    let partner = index % self.right.count();
                    let end = partner
                        .checked_add(1)
                        .verified("a fiber partner is below its nonzero recipient count");
                    (partner, end, 1)
                }
                HopClass::Fiber => (index, self.left.count(), self.right.count()),
                HopClass::SingleMany if own.count() == 1 => (0, other.count(), 1),
                HopClass::SingleMany => (0, 1, 1),
                HopClass::DataDependent => (0, 0, 1),
            },
        };
        std::iter::successors((start < end).then_some(start), move |index| {
            index.checked_add(stride).filter(|next| *next < end)
        })
        .map(move |index| other.unit(index))
    }
}

/// Whether rows can pass directly between `unit` of the scheduled `node` and the unit `relay_unit`
/// of a relay that node reads or writes.
///
/// [`UnitCorrespondence`] relates all units of two nodes of a validated graph. A schedule carries
/// the units alone, so this answers for one pair of them, and answers yes wherever the rows
/// themselves decide which unit they reach.
pub(in crate::registry) fn units_exchange_rows(
    node: &PlacedNode<'_>,
    unit: Unit,
    relay_unit: Unit,
) -> bool {
    let UnitKind::Partition(partition) = relay_unit.kind() else {
        return true;
    };
    match unit.kind() {
        UnitKind::Single => true,
        UnitKind::Partition(own) => own == partition,
        UnitKind::Instance(index) => match node.node.config.as_ref() {
            // Instance `p` reads the transport partition whose keys partition `p` holds.
            Model::Ingestor(ingestor)
                if ingestor.input.instances() == Some(IngestorInstances::PerTransportPartition) =>
            {
                index == u64::from(partition)
            }
            // Partition `p` goes to instance `p mod n`, which is instance `p` where each partition
            // has an instance of its own.
            Model::Emitter(_) => {
                let instances: u64 = node.placement.units.len().arch_into();
                u64::from(partition).checked_rem(instances) == Some(index)
            }
            _ => true,
        },
    }
}

pub(in crate::registry) struct UnitPlacementGroups {
    pub groups: Vec<Vec<NodeUnitRef>>,
    pub by_member: BTreeMap<NodeUnitRef, usize>,
}

impl UnitPlacementGroups {
    pub fn decide(graph: &ActiveGraph, placement: &EffectivePlacementPlan) -> Self {
        // Identity components share one ordinal mapping. Expand that component once, rather
        // than repeating the same unit unions for every edge of a dense corridor.
        let mut identities = BTreeMap::new();
        let mut identity_components = UnionFind::<usize>::new(0);
        for (pair, resolved) in &placement.pairs {
            if resolved.policy != PlacementPolicy::RequireColocation {
                continue;
            }
            match resolved.correspondence.class {
                HopClass::Identity => connect(
                    &mut identities,
                    &mut identity_components,
                    pair.left.clone(),
                    pair.right.clone(),
                ),
                HopClass::Fiber => {
                    connect(
                        &mut identities,
                        &mut identity_components,
                        pair.left.clone(),
                        pair.left.clone(),
                    );
                    connect(
                        &mut identities,
                        &mut identity_components,
                        pair.right.clone(),
                        pair.right.clone(),
                    );
                }
                HopClass::SingleMany | HopClass::DataDependent => {
                    unreachable!("validation refuses a hard policy on this hop class")
                }
            }
        }
        for node in graph.graph.node_weights() {
            let relays = match (&node.ingestor_units, &node.emitter_units) {
                (Some(IngestorUnits::PerTransportPartition { relays, .. }), _)
                | (_, Some(EmitterUnits::PerPartition { relays, .. })) => relays,
                _ => continue,
            };
            for relay in relays {
                connect(
                    &mut identities,
                    &mut identity_components,
                    node.node_ref(),
                    nervix_models::NodeRef::new(ModelKind::Relay, relay.clone()),
                );
            }
        }
        let mut identity_members =
            BTreeMap::<usize, Vec<(nervix_models::NodeRef, UnitLayout)>>::new();
        for (member, index) in &identities {
            let node = graph
                .node(member.kind, &member.identifier)
                .verified("every placement or intake member belongs to this validated graph");
            identity_members
                .entry(identity_components.find(*index))
                .or_default()
                .push((member.clone(), UnitLayout::of(node)));
        }
        let mut members = BTreeMap::new();
        let mut components = UnionFind::<usize>::new(0);
        for identity in identity_members.values() {
            // A member awaiting its topology has no unit yet, and joins its component once it is
            // observed; the others correspond ordinal for ordinal meanwhile.
            let mut placed = identity
                .iter()
                .filter(|(_, layout)| *layout != UnitLayout::AwaitingTopology);
            let Some((first, first_layout)) = placed.next() else {
                continue;
            };
            for (other, layout) in placed {
                for index in 0..first_layout.count() {
                    connect(
                        &mut members,
                        &mut components,
                        NodeUnitRef::new(first.clone(), first_layout.unit(index)),
                        NodeUnitRef::new(other.clone(), layout.unit(index)),
                    );
                }
            }
        }
        let mut collapsed = BTreeSet::new();
        let mut fibers = BTreeSet::new();
        for (pair, resolved) in &placement.pairs {
            let correspondence = resolved.correspondence;
            if resolved.policy != PlacementPolicy::RequireColocation
                || correspondence.class != HopClass::Fiber
            {
                continue;
            }
            let left_component = identity_components.find(identities[&pair.left]);
            let right_component = identity_components.find(identities[&pair.right]);
            if !fibers.insert((left_component, right_component)) {
                continue;
            }
            if correspondence.right.count() == 1 {
                // Every current single-emitter fiber joins all ordinals of its input identity
                // component. Collapse it once even when several emitters consume that component.
                // A relay awaiting its topology has no ordinal to join yet.
                let Some(first) = correspondence.left.units().next() else {
                    continue;
                };
                let first = NodeUnitRef::new(pair.left.clone(), first);
                if collapsed.insert(left_component) {
                    for unit in correspondence.left.units().skip(1) {
                        connect(
                            &mut members,
                            &mut components,
                            first.clone(),
                            NodeUnitRef::new(pair.left.clone(), unit),
                        );
                    }
                }
                connect(
                    &mut members,
                    &mut components,
                    first,
                    NodeUnitRef::new(pair.right.clone(), correspondence.right.unit(0)),
                );
            } else {
                for left in correspondence.left.units() {
                    for right in correspondence.partners(true, left) {
                        connect(
                            &mut members,
                            &mut components,
                            NodeUnitRef::new(pair.left.clone(), left),
                            NodeUnitRef::new(pair.right.clone(), right),
                        );
                    }
                }
            }
        }
        let mut grouped = BTreeMap::<usize, Vec<NodeUnitRef>>::new();
        for (member, index) in members {
            grouped
                .entry(components.find(index))
                .or_default()
                .push(member);
        }
        let mut groups = grouped.into_values().collect::<Vec<_>>();
        groups.sort_by(|left, right| left.first().cmp(&right.first()));
        let by_member = groups
            .iter()
            .enumerate()
            .flat_map(|(index, group)| group.iter().cloned().map(move |member| (member, index)))
            .collect();
        Self { groups, by_member }
    }
}

fn connect<K: Ord>(
    members: &mut BTreeMap<K, usize>,
    components: &mut UnionFind<usize>,
    left: K,
    right: K,
) {
    let mut index = |member| {
        *members
            .entry(member)
            .or_insert_with(|| components.new_set())
    };
    let left = index(left);
    let right = index(right);
    components.union(left, right);
}

#[cfg(test)]
mod tests {
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{
        BranchKeyFingerprint, CreateIngestor, EmitterInstances, IngestorEntity, IngestorInput,
        IngestorInstances, InheritedPartitionLayout, KafkaIngestor, KafkaOffsetMode,
        KafkaTopicIngestor, Model, ModelIndex, ModelName, NodeParametrization,
        ParametrizerPartitions, PartitionTopology,
    };
    use nonzero_ext::nonzero;
    use petgraph::visit::EdgeRef as _;

    use super::*;
    use crate::registry::{
        domain_state::DomainState,
        error::RegistryError,
        placement::PlacementPair,
        test_fixtures::{
            branch_schema, client_model, codec, emitter, error_arms,
            explicitly_unparametrized_relay, ingestor_statement, junction, named, parametrizer,
            parametrizer_for_relay, parametrizer_name_for_relay, reingestor, relay_parametrized_by,
            relay_parametrized_by_relay_parametrizer, relay_parametrized_like, schema, wire_schema,
        },
    };

    const POLICIES: [PlacementPolicy; 4] = [
        PlacementPolicy::Neutral,
        PlacementPolicy::RequireColocation,
        PlacementPolicy::PreferColocation,
        PlacementPolicy::SuggestSeparation,
    ];

    fn kafka_topic(ingestor: &mut CreateIngestor) -> &mut KafkaTopicIngestor {
        let IngestorInput::Transport(input) = &mut ingestor.input else {
            unreachable!("the fixture reads a transport")
        };
        let IngestorEntity::Kafka(KafkaIngestor::Topic(topic)) = &mut input.source else {
            unreachable!("the fixture reads a Kafka topic")
        };
        topic
    }

    /// Relay `events` of parametrizer `by_events`, declared as `declaration`, written by a Kafka
    /// reader whose instances follow the transport partitions and by two competing readers, and
    /// read by every consumer whose hop could depend on the partition count: a junction, a
    /// reingestor, and an emitter of each instancing form.
    fn inherited_graph(declaration: ParametrizerPartitions) -> ActiveGraph {
        let Model::Parametrizer(mut parametrization) = parametrizer_for_relay("events", "row")
        else {
            unreachable!("the fixture declares a parametrizer");
        };
        parametrization.partitions = declaration;
        let mut reader = ingestor_statement("reader", "events", "json", "broker", &["value"]);
        let topic = kafka_topic(&mut reader);
        topic.offset_mode = KafkaOffsetMode::Domain;
        topic.instances = IngestorInstances::PerTransportPartition;
        let mut competing = ingestor_statement("competing", "events", "json", "broker", &["value"]);
        kafka_topic(&mut competing).instances = IngestorInstances::Count(nonzero!(2u64));
        let emitter_with = |name: &str, instances: EmitterInstances| {
            let Model::Emitter(mut sink) = emitter(name, "events", "json", "broker") else {
                unreachable!("the fixture emits to Kafka");
            };
            sink.instances = instances;
            Model::Emitter(sink)
        };
        let models: ModelIndex = [
            schema("row"),
            wire_schema("event_wire"),
            codec("json", "row"),
            client_model("broker"),
            Model::Parametrizer(parametrization),
            relay_parametrized_by_relay_parametrizer("events", "row"),
            Model::Ingestor(reader),
            Model::Ingestor(competing),
            relay_parametrized_like("clean", "row", "events"),
            junction("forward", &["events"], "clean"),
            explicitly_unparametrized_relay("collapsed", "row"),
            reingestor("collapse", "events", "collapsed", &[]),
            emitter_with("single", EmitterInstances::ONE),
            emitter_with("counted", EmitterInstances::Count(nonzero!(2u64))),
            emitter_with("follower", EmitterInstances::PerPartition),
        ]
        .into_iter()
        .collect();
        DomainState::build(&named("inherited"), &models)
            .assured("the inherited fixture graph validates")
            .graph
    }

    /// `graph` once the leader has observed `layout` for `by_events`.
    fn observed(graph: &ActiveGraph, layout: InheritedPartitionLayout) -> ActiveGraph {
        let topology = PartitionTopology {
            parametrizers: BTreeMap::from([(parametrizer_name_for_relay("events"), layout)]),
            ..PartitionTopology::default()
        };
        graph
            .resolve_partition_topology(&named("inherited"), &topology, None, None)
            .assured("an observed count resolves every inherited unit")
            .into_owned()
    }

    /// The policies each placement hop of `graph` admits, in the order of `POLICIES`.
    fn admitted_policies(graph: &ActiveGraph) -> BTreeMap<PlacementPair, [bool; 4]> {
        graph
            .placement
            .effective()
            .pairs
            .iter()
            .map(|(pair, resolved)| {
                (
                    pair.clone(),
                    POLICIES.map(|policy| resolved.correspondence.class.permits(policy)),
                )
            })
            .collect()
    }

    fn hop_class(
        graph: &ActiveGraph,
        left: (ModelKind, &str),
        right: (ModelKind, &str),
    ) -> HopClass {
        let node = |(kind, name): (ModelKind, &str)| {
            graph
                .node(kind, &named::<ModelName>(name))
                .assured("the fixture declares this graph node")
        };
        UnitCorrespondence::decide(node(left), node(right)).class
    }

    #[test]
    fn an_inherited_relay_feeding_a_single_emitter_is_a_fiber_before_and_after_observation() {
        let graph = inherited_graph(ParametrizerPartitions::Inherited);
        let hop = |graph: &ActiveGraph| {
            hop_class(
                graph,
                (ModelKind::Relay, "events"),
                (ModelKind::Emitter, "single"),
            )
        };
        assert_eq!(hop(&graph), HopClass::Fiber, "awaiting the topology");
        for count in [nonzero!(1u16), nonzero!(2u16), nonzero!(5u16)] {
            let observed = observed(&graph, InheritedPartitionLayout::Identity(count));
            assert_eq!(
                hop(&observed),
                HopClass::Fiber,
                "{count} observed partitions"
            );
        }
    }

    #[test]
    fn every_hop_admits_the_same_policies_awaiting_the_topology_and_under_each_observed_count() {
        for declaration in [
            ParametrizerPartitions::Inherited,
            ParametrizerPartitions::InheritedGrouped(nonzero!(1u16)),
            ParametrizerPartitions::InheritedGrouped(nonzero!(3u16)),
        ] {
            let graph = inherited_graph(declaration);
            let awaiting = admitted_policies(&graph);
            assert!(!awaiting.is_empty(), "the fixture has placement hops");
            for count in [
                nonzero!(1u16),
                nonzero!(2u16),
                nonzero!(3u16),
                nonzero!(4u16),
            ] {
                let layout = match declaration {
                    ParametrizerPartitions::InheritedGrouped(groups) => {
                        InheritedPartitionLayout::Grouped {
                            source_count: count.into(),
                            groups,
                        }
                    }
                    ParametrizerPartitions::Inherited | ParametrizerPartitions::Direct(_) => {
                        InheritedPartitionLayout::Identity(count)
                    }
                };
                let observed = admitted_policies(&observed(&graph, layout));
                for (pair, policies) in &awaiting {
                    assert_eq!(
                        observed.get(pair),
                        Some(policies),
                        "{declaration:?} observed with {count} transport partitions changes the \
                         policies {pair:?} admits"
                    );
                }
                assert_eq!(observed.len(), awaiting.len(), "{declaration:?}, {count}");
            }
        }
    }

    fn partition_corridor(partitions: NonZeroU16, processors: u8) -> ActiveGraph {
        let Model::Parametrizer(mut parametrization) = parametrizer("tenants", "tenant_key") else {
            unreachable!("the fixture builds a parametrizer declaration");
        };
        parametrization.partitions = ParametrizerPartitions::Direct(partitions);
        let mut models = vec![
            schema("record"),
            branch_schema("tenant_key", &["tenant"]),
            Model::Parametrizer(parametrization),
            relay_parametrized_by("incoming", "record", "tenants"),
        ];
        let mut upstream = String::from("incoming");
        for index in 0..processors {
            let downstream = format!("relay_{index}");
            models.push(relay_parametrized_by(&downstream, "record", "tenants"));
            let name = format!("junction_{index}");
            let Model::Junction(mut processor) = junction(&name, &[&upstream], &downstream) else {
                unreachable!("the fixture builds a junction declaration");
            };
            processor.parametrized_by = NodeParametrization::parametrized_by(named("tenants"));
            models.push(Model::Junction(processor));
            upstream = downstream;
        }
        let models = models.into_iter().collect();
        DomainState::build(&named("partition_corridor"), &models)
            .assured("the generated corridor uses one schema and one parametrization")
            .graph
    }

    #[test]
    fn bolero_branch_hops_keep_the_partition_of_the_same_parametrization() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(32)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let count = u16::from(1 + arbitrary.entropy().byte() % 8);
                let count = NonZeroU16::new(count).assured("the generated count is nonzero");
                let processors = 1 + arbitrary.entropy().byte() % 4;
                let seeds: [nervix_models::PartitionSeed; 8] = std::array::from_fn(|index| {
                    let tenant = format!("tenant_{index}_{}", arbitrary.entropy().byte());
                    let key = serde_json::json!({ "tenant": tenant }).to_string();
                    BranchKeyFingerprint::of_canonical_text(&key).partition_seed()
                });
                let graph = partition_corridor(count, processors);
                let mut verified_hops = 0;
                for edge in graph.graph.edge_references() {
                    if !edge.weight().is_runtime_flow_edge() {
                        continue;
                    }
                    let left = &graph.graph[edge.source()];
                    let right = &graph.graph[edge.target()];
                    let left_parametrization = left
                        .resolved_parametrization
                        .as_ref()
                        .assured("a corridor input");
                    let right_parametrization = right
                        .resolved_parametrization
                        .as_ref()
                        .assured("a corridor output");
                    assert_eq!(left_parametrization.parametrizer(), Some(&named("tenants")));
                    assert_eq!(left_parametrization, right_parametrization);
                    let correspondence = UnitCorrespondence::decide(left, right);
                    assert_eq!(correspondence.class, HopClass::Identity);
                    for seed in seeds {
                        let partition = left_parametrization
                            .partitions()
                            .assured("the layout is resolved");
                        let unit = partition.unit_of(seed);
                        let target = right_parametrization
                            .partitions()
                            .assured("the layout is resolved");
                        assert_eq!(target.unit_of(seed), unit);
                        assert_eq!(
                            correspondence.partners(true, unit).collect::<Vec<_>>(),
                            [unit]
                        );
                        assert_eq!(
                            correspondence.partners(false, unit).collect::<Vec<_>>(),
                            [unit]
                        );
                    }
                    verified_hops += 1;
                }
                assert_eq!(verified_hops, usize::from(processors) * 2);
            });
    }

    /// The shape of a generated graph around relay `events`: all a hop class could depend on.
    #[derive(Debug, Clone)]
    struct GeneratedShape {
        declaration: ParametrizerPartitions,
        reader: IngestorInstances,
        junctions: usize,
        emitters: Vec<EmitterInstances>,
        reingestor: bool,
        error_arms: bool,
        policy: Option<PlacementPolicy>,
    }

    impl GeneratedShape {
        fn generate(arbitrary: &mut Arbitrary<'_>) -> Self {
            let entropy = arbitrary.entropy();
            let kind = entropy.byte() % 3;
            let count =
                NonZeroU16::new(u16::from(1 + entropy.byte() % 4)).assured("one through four");
            let declaration = match kind {
                0 => ParametrizerPartitions::Direct(count),
                1 => ParametrizerPartitions::Inherited,
                _ => ParametrizerPartitions::InheritedGrouped(count),
            };
            let reader = if entropy.flag() {
                IngestorInstances::PerTransportPartition
            } else {
                IngestorInstances::Count(
                    NonZeroU64::new(u64::from(1 + entropy.byte() % 3)).assured("one through three"),
                )
            };
            let junctions = entropy.count(2);
            let emitters = (0..entropy.count(3))
                .map(|_| match entropy.byte() % 3 {
                    0 => EmitterInstances::ONE,
                    1 => EmitterInstances::Count(
                        NonZeroU64::new(u64::from(2 + entropy.byte() % 2)).assured("two or three"),
                    ),
                    _ => EmitterInstances::PerPartition,
                })
                .collect();
            let reingestor = entropy.flag();
            let error_arms = entropy.flag();
            let policy = entropy.flag().then(|| entropy.pick(POLICIES));
            Self {
                declaration,
                reader,
                junctions,
                emitters,
                reingestor,
                error_arms,
                policy,
            }
        }

        fn models(&self) -> ModelIndex {
            let Model::Parametrizer(mut parametrization) = parametrizer_for_relay("events", "row")
            else {
                unreachable!("the fixture declares a parametrizer");
            };
            parametrization.partitions = self.declaration;
            let mut reader = ingestor_statement("reader", "events", "json", "broker", &["value"]);
            let topic = kafka_topic(&mut reader);
            topic.instances = self.reader;
            if self.reader == IngestorInstances::PerTransportPartition {
                topic.offset_mode = KafkaOffsetMode::Domain;
            }
            let failing = |arms: &mut nervix_models::ErrorArms| {
                if self.error_arms {
                    *arms =
                        error_arms("ON ANY ERROR SEND TO failed_events SET value = input.value");
                }
            };
            let mut models = vec![
                schema("row"),
                wire_schema("event_wire"),
                codec("json", "row"),
                client_model("broker"),
                Model::Parametrizer(parametrization),
                relay_parametrized_by_relay_parametrizer("events", "row"),
                relay_parametrized_like("failed_events", "row", "events"),
                Model::Ingestor(reader),
            ];
            let mut upstream = String::from("events");
            for index in 0..self.junctions {
                let downstream = format!("relay_{index}");
                models.push(relay_parametrized_like(&downstream, "row", "events"));
                let Model::Junction(mut forward) =
                    junction(&format!("junction_{index}"), &[&upstream], &downstream)
                else {
                    unreachable!("the fixture builds a junction");
                };
                forward.parametrized_by =
                    NodeParametrization::parametrized_by(parametrizer_name_for_relay("events"));
                failing(&mut forward.error_arms);
                models.push(Model::Junction(forward));
                upstream = downstream;
            }
            for (index, instances) in self.emitters.iter().enumerate() {
                let Model::Emitter(mut sink) =
                    emitter(&format!("emitter_{index}"), "events", "json", "broker")
                else {
                    unreachable!("the fixture emits to Kafka");
                };
                sink.instances = *instances;
                failing(&mut sink.error_arms);
                models.push(Model::Emitter(sink));
            }
            if self.reingestor {
                models.push(explicitly_unparametrized_relay("collapsed", "row"));
                models.push(reingestor("collapse", "events", "collapsed", &[]));
            }
            if let Some(policy) = self.policy {
                models.push(Model::Placement(
                    nervix_models::CreatePlacement::domain_wide(named("everything"), policy, None),
                ));
            }
            models.into_iter().collect()
        }

        /// The layouts an observation can give `by_events`, none for a direct declaration.
        fn observations(&self) -> Vec<InheritedPartitionLayout> {
            (1..=6u16)
                .map(|count| NonZeroU16::new(count).assured("one through six"))
                .filter_map(|count| match self.declaration {
                    ParametrizerPartitions::Direct(_) => None,
                    ParametrizerPartitions::Inherited => {
                        Some(InheritedPartitionLayout::Identity(count))
                    }
                    ParametrizerPartitions::InheritedGrouped(groups) => {
                        Some(InheritedPartitionLayout::Grouped {
                            source_count: count.into(),
                            groups,
                        })
                    }
                })
                .collect()
        }
    }

    #[test]
    fn bolero_a_hop_admits_the_same_policies_under_every_observed_count() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(32)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let shape = GeneratedShape::generate(&mut arbitrary);
                let graph = match DomainState::build(&named("inherited"), &shape.models()) {
                    Ok(state) => state.graph,
                    Err(report) => {
                        // A rule a hop cannot carry is refused when it is committed, never later.
                        assert!(
                            matches!(
                                report.current_context(),
                                RegistryError::PlacementHopPolicy { .. }
                            ),
                            "{shape:?} is a valid graph apart from its rule: {report:?}"
                        );
                        return;
                    }
                };
                let awaiting = admitted_policies(&graph);
                let failed_events = nervix_models::NodeRef::new(
                    ModelKind::Relay,
                    named::<ModelName>("failed_events"),
                );
                assert!(
                    awaiting
                        .keys()
                        .all(|pair| pair.left != failed_events && pair.right != failed_events),
                    "{shape:?}: a route from error arms is no placement hop"
                );
                assert!(graph.placement_plan().rules.len() <= 1, "{shape:?}");
                for layout in shape.observations() {
                    let topology = PartitionTopology {
                        parametrizers: BTreeMap::from([(
                            parametrizer_name_for_relay("events"),
                            layout,
                        )]),
                        ..PartitionTopology::default()
                    };
                    let observed = graph
                        .resolve_partition_topology(&named("inherited"), &topology, None, None)
                        .unwrap_or_else(|report| {
                            panic!(
                                "{shape:?} fails its committed rule under {layout:?}: {report:?}"
                            )
                        });
                    assert_eq!(
                        admitted_policies(&observed),
                        awaiting,
                        "{shape:?} admits other policies under {layout:?}"
                    );
                    assert!(observed.placement_plan().rules.len() <= 1, "{shape:?}");
                }
            });
    }

    #[test]
    fn a_required_hop_awaiting_its_topology_binds_its_units_once_it_is_observed() {
        let shapes = [
            // Every hop around a relay of four grouped partitions is identity or a fiber.
            GeneratedShape {
                declaration: ParametrizerPartitions::InheritedGrouped(nonzero!(4u16)),
                reader: IngestorInstances::PerTransportPartition,
                junctions: 1,
                emitters: vec![EmitterInstances::ONE, EmitterInstances::PerPartition],
                reingestor: false,
                error_arms: true,
                policy: Some(PlacementPolicy::RequireColocation),
            },
            // A relay of one grouped partition is single by declaration but has no unit before
            // the observation, while the single units around it already have theirs.
            GeneratedShape {
                declaration: ParametrizerPartitions::InheritedGrouped(nonzero!(1u16)),
                reader: IngestorInstances::Count(nonzero!(1u64)),
                junctions: 0,
                emitters: vec![EmitterInstances::ONE],
                reingestor: true,
                error_arms: false,
                policy: Some(PlacementPolicy::RequireColocation),
            },
        ];
        let events = nervix_models::NodeRef::new(ModelKind::Relay, named::<ModelName>("events"));
        let grouped_events = |graph: &ActiveGraph| {
            graph
                .placement_plan()
                .require_groups
                .iter()
                .flat_map(|group| &group.members)
                .filter(|member| member.node == events)
                .count()
        };
        for shape in shapes {
            let graph = DomainState::build(&named("inherited"), &shape.models())
                .assured("every hop of the shape carries a requirement")
                .graph;
            assert_eq!(grouped_events(&graph), 0, "{shape:?} awaiting the topology");
            for layout in shape.observations() {
                let observed = observed(&graph, layout);
                let units = observed
                    .node(ModelKind::Relay, &named::<ModelName>("events"))
                    .assured("the shape declares relay events")
                    .placement_units()
                    .len();
                assert!(units > 0, "{shape:?} under {layout:?}");
                assert_eq!(
                    grouped_events(&observed),
                    units,
                    "{shape:?} under {layout:?}"
                );
            }
        }
    }

    #[test]
    fn hop_classes_admit_only_policies_with_a_defined_unit_mapping() {
        let policies = [
            PlacementPolicy::Neutral,
            PlacementPolicy::RequireColocation,
            PlacementPolicy::PreferColocation,
            PlacementPolicy::SuggestSeparation,
        ];
        for (class, expected) in [
            (HopClass::Identity, [true, true, true, true]),
            (HopClass::Fiber, [true, true, true, true]),
            (HopClass::SingleMany, [true, false, false, true]),
            (HopClass::DataDependent, [true, false, false, false]),
        ] {
            assert_eq!(policies.map(|policy| class.permits(policy)), expected);
        }
    }

    #[test]
    fn identity_maps_exact_ordinals_across_instance_and_partition_kinds() {
        let correspondence = UnitCorrespondence {
            class: HopClass::Identity,
            left: UnitLayout::Instances(nonzero!(2u64)),
            right: UnitLayout::Partitions(nonzero!(2u16)),
        };
        for index in 0..2 {
            let instance = Unit::try_instance(index).assured("small instance");
            let partition = Unit::partition(u32::try_from(index).assured("small partition"));
            assert_eq!(
                correspondence.partners(true, instance).collect::<Vec<_>>(),
                [partition]
            );
            assert_eq!(
                correspondence
                    .partners(false, partition)
                    .collect::<Vec<_>>(),
                [instance]
            );
        }
        assert!(correspondence.partners(true, Unit::SINGLE).next().is_none());
        assert!(
            correspondence
                .partners(false, Unit::partition(2))
                .next()
                .is_none()
        );
    }

    #[test]
    fn a_single_emitter_fiber_has_all_partition_partners_in_reverse() {
        let correspondence = UnitCorrespondence {
            class: HopClass::Fiber,
            left: UnitLayout::Partitions(nonzero!(3u16)),
            right: UnitLayout::Single,
        };
        for index in 0..3 {
            assert_eq!(
                correspondence
                    .partners(true, Unit::partition(index))
                    .collect::<Vec<_>>(),
                [Unit::SINGLE]
            );
        }
        assert_eq!(
            correspondence
                .partners(false, Unit::SINGLE)
                .collect::<Vec<_>>(),
            [Unit::partition(0), Unit::partition(1), Unit::partition(2)]
        );
    }
}
