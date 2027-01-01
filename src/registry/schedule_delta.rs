//! The runtime activation implied by two domain schedules.
//!
//! Layer: decisions.
//!
//! - **Owns.** Pure classification of schedule changes into unchanged, dynamic, entity-swap and
//!   domain-rebuild activation decisions. A node a change drops decides none of them: every node
//!   destroys its runtime in place apart from that decision.
//! - **Depends on.** Scheduled vocabulary, its one answer to which relays a Model reads and writes,
//!   and model-change classification.
//! - **Must not know.** Runtime tasks, control-plane coordination, persistence or presentation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_models::{
    ClientName, DomainSchedule, DynamicModelUpdate, IngestorInput, IngestorReference, Model,
    ModelChangeAspect, ModelChangeAspects, ModelKind, NodeRef, NodeUnitRef, ParametrizerName,
    QuiesceLevel, RelayName, ResolvedParametrization, ScheduledDomain, ScheduledNode,
    WasmStateResetPhase,
};
use sorted_vec::SortedSet;

use super::graph::is_schedulable_model;

/// How the partition epochs of two schedules differ, parametrizer by parametrizer.
struct EpochChanges {
    /// Parametrizers whose count changed: a committed change began the next epoch.
    recounted: BTreeSet<ParametrizerName>,
    /// Parametrizers whose epoch and count are the same and whose transition ended.
    retired: BTreeSet<ParametrizerName>,
}

impl EpochChanges {
    fn between(existing: &DomainSchedule, desired: &DomainSchedule) -> Self {
        let mut recounted = BTreeSet::new();
        let mut retired = BTreeSet::new();
        for (parametrizer, epoch) in &desired.partition_epochs {
            let Some(current) = existing.partition_epochs.get(parametrizer) else {
                recounted.insert(parametrizer.clone());
                continue;
            };
            if current == epoch {
                continue;
            }
            if current.number == epoch.number && current.partitions == epoch.partitions {
                retired.insert(parametrizer.clone());
            } else {
                recounted.insert(parametrizer.clone());
            }
        }
        for parametrizer in existing.partition_epochs.keys() {
            if !desired.partition_epochs.contains_key(parametrizer) {
                recounted.insert(parametrizer.clone());
            }
        }
        Self { recounted, retired }
    }
}

/// The schedule residue a node may change without a rebuild, decided by how its model changed and
/// whether its parametrizer's partition epoch changed.
#[derive(Debug, Clone, Copy)]
struct ScheduleResidueChanges {
    /// A schema fingerprint that an entity-level change can replace in place.
    schema_fingerprint: bool,
    /// A reingestor's or generator's model-derived residue.
    model_derived: bool,
    /// An ingestor's unit schedule.
    ingestor_schedule: bool,
    /// The partition count the node's parametrizer places keys by.
    partitions: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScheduleDelta {
    Unchanged,
    Dynamic(Vec<DynamicModelUpdate>),
    EntitySwap {
        entities: Vec<NodeRef>,
        /// The units that run on another cluster node from then on, or run for the first time.
        reassignments: Vec<NodeUnitRef>,
        /// The units that go on running where they run, and only gain or lose replicas.
        replica_changes: Vec<NodeUnitRef>,
        dynamic_updates: Vec<DynamicModelUpdate>,
    },
    Rebuild,
}

/// Whether `client` can reload its mounted resource version live on running emitters without
/// pausing and rebuilding the domain. Clients used by ingestors still require a domain pause
/// and rebuild so their source sessions restart against the new mount.
pub(in crate::registry) fn models_support_live_client_mount_reload<'a>(
    models: impl IntoIterator<Item = &'a Model>,
    client: &ClientName,
) -> bool {
    !models.into_iter().any(|model| {
        let Model::Ingestor(ingestor) = model else {
            return false;
        };
        let IngestorInput::Transport(input) = &ingestor.input else {
            return false;
        };
        matches!(
            input.source.reference(),
            IngestorReference::Client(referenced) if referenced == client
        )
    })
}

impl ScheduleDelta {
    pub(crate) fn between(
        existing: Option<&ScheduledDomain>,
        desired: Option<&ScheduledDomain>,
    ) -> Self {
        match (existing, desired) {
            (Some(existing), Some(desired)) => Self::classify(existing, desired),
            (None, None) => Self::Unchanged,
            (Some(existing), None) => {
                if Self::has_executable_nodes(&existing.schedule) {
                    Self::Rebuild
                } else {
                    Self::Dynamic(Vec::new())
                }
            }
            (None, Some(desired)) => {
                if Self::has_executable_nodes(&desired.schedule) {
                    Self::Rebuild
                } else {
                    Self::Dynamic(Vec::new())
                }
            }
        }
    }

    /// Whether `desired` changes the partition count of a parametrizer `existing` places keys by,
    /// beginning the parametrizer's next partition epoch.
    pub(crate) fn changes_a_partition_count(
        existing: &DomainSchedule,
        desired: &DomainSchedule,
    ) -> bool {
        !EpochChanges::between(existing, desired)
            .recounted
            .is_empty()
    }

    fn has_executable_nodes(schedule: &DomainSchedule) -> bool {
        schedule
            .nodes
            .values()
            .any(|node| is_schedulable_model(node.config.as_ref()))
    }

    pub(crate) fn classify(existing: &ScheduledDomain, desired: &ScheduledDomain) -> Self {
        if existing == desired {
            return Self::Unchanged;
        }
        let ScheduledDomain {
            schedule: existing,
            placement: existing_placement,
        } = existing;
        let ScheduledDomain {
            schedule: desired,
            placement: desired_placement,
        } = desired;
        if existing.domain != desired.domain {
            return Self::Rebuild;
        }

        let mut updates = Vec::new();
        let mut entities = Vec::new();
        let mut reassignments = Vec::new();
        let mut replica_changes = Vec::new();
        // A parametrizer whose partition count changes moves its keys between units of the same
        // entities, so every entity it reaches is replaced in place rather than the domain rebuilt.
        // A retired transition changes only the entities that keep state per key, and in place:
        // their units stop claiming keys and their holding units end, while every task that keeps
        // its unit keeps running with its input.
        let epochs = EpochChanges::between(existing, desired);
        let mut moving = Self::repartitioned_entities(existing, &epochs.recounted);
        moving.extend(Self::repartitioned_entities(desired, &epochs.recounted));
        let mut retiring = Self::keyed_entities(existing, &epochs.retired);
        retiring.extend(Self::keyed_entities(desired, &epochs.retired));
        for (identity, desired_node) in &desired.nodes {
            let Some(existing_node) = existing.nodes.get(identity) else {
                if is_schedulable_model(desired_node.config.as_ref()) {
                    return Self::Rebuild;
                }
                continue;
            };
            if let nervix_models::Model::Ingestor(ingestor) = desired_node.config.as_ref()
                && (existing.partition_topology.sources.get(&ingestor.name)
                    != desired.partition_topology.sources.get(&ingestor.name)
                    || existing
                        .partition_topology
                        .suspended
                        .contains(&ingestor.name)
                        != desired
                            .partition_topology
                            .suspended
                            .contains(&ingestor.name))
            {
                entities.push(desired_node.identity());
            }
            let repartitions = moving.contains(identity);
            let retires = retiring.contains(identity);
            let existing_units = &existing_placement.of(identity).units;
            let desired_units = &desired_placement.of(identity).units;
            for (unit, desired) in desired_units {
                let reassigned = NodeUnitRef::new(desired_node.identity(), *unit);
                match existing_units.get(unit) {
                    Some(existing) if existing.has_same_assignment_as(desired) => {}
                    // Every cluster node a server listener is assigned to runs it.
                    Some(existing)
                        if existing.stays_on_its_node_as(desired)
                            && !desired_node.executes_on_every_cluster_node() =>
                    {
                        replica_changes.push(reassigned);
                    }
                    Some(_) | None => reassignments.push(reassigned),
                }
            }
            if !repartitions
                && !retires
                && existing_units
                    .keys()
                    .any(|unit| !desired_units.contains_key(unit))
            {
                return Self::Rebuild;
            }
            if repartitions {
                entities.push(desired_node.identity());
            }
            // A swap of the same entity for another change starts its units outside the
            // transition, which leaves the retirement nothing to do there.
            if retires {
                updates.push(DynamicModelUpdate::PartitionTransitionRetired {
                    node: desired_node.identity(),
                });
            }
            let aspects = existing_node
                .config
                .change_aspects_against(&desired_node.config);
            let level = aspects.quiesce_level();
            let mut resets = Vec::new();
            for (unit, desired) in desired_units {
                if existing_units
                    .get(unit)
                    .is_some_and(|existing| existing.wasm_state_reset != desired.wasm_state_reset)
                    && let Some(reset) = &desired.wasm_state_reset
                    && !resets.contains(reset)
                {
                    resets.push(reset.clone());
                }
            }
            for reset in resets {
                updates.push(DynamicModelUpdate::WasmStateReset {
                    processor: desired_node.identifier.clone(),
                    reset,
                });
            }
            // A coordinated reset replaces its selected branch tasks inside their unit supervisor.
            // Binding changes and forced recovery still replace the complete processor.
            let generations_changed = desired_units.iter().any(|(unit, desired)| {
                existing_units.get(unit).is_some_and(|existing| {
                    existing.wasm_state_generations != desired.wasm_state_generations
                        && !Self::is_coordinated_wasm_reset(existing, desired)
                })
            });
            if generations_changed {
                entities.push(desired_node.identity());
            }
            let schema_fingerprint_may_change = level == QuiesceLevel::EntityPause
                && (desired_node.kind() == ModelKind::Emitter
                    || aspects.replaces_processor_key()
                    || Self::redefines_waiting_records(desired_node.kind(), &aspects));
            let model_derived_residue_may_change = matches!(
                desired_node.kind(),
                ModelKind::Reingestor | ModelKind::Generator
            ) && level == QuiesceLevel::EntityPause;
            let ingestor_schedule_residue_may_change = desired_node.kind() == ModelKind::Ingestor
                && (level == QuiesceLevel::EntityPause || repartitions);
            if !Self::same_schedule_residue(
                existing_node,
                desired_node,
                ScheduleResidueChanges {
                    schema_fingerprint: schema_fingerprint_may_change,
                    model_derived: model_derived_residue_may_change,
                    ingestor_schedule: ingestor_schedule_residue_may_change,
                    partitions: repartitions,
                },
            ) {
                return Self::Rebuild;
            }
            if aspects.is_empty() {
                continue;
            }
            match level {
                QuiesceLevel::Dynamic if aspects.is_control_plane_only() => {}
                QuiesceLevel::Dynamic => {
                    if aspects.dynamic_updates().is_empty() {
                        return Self::Rebuild;
                    }
                    for update in aspects.dynamic_updates() {
                        if let DynamicModelUpdate::ClientMountVersion { client } = update
                            && !Self::client_supports_live_mount_reload(existing, desired, client)
                        {
                            return Self::Rebuild;
                        }
                    }
                    updates.extend(aspects.dynamic_updates().iter().cloned());
                }
                QuiesceLevel::EntityPause => {
                    // A declaration without a runtime of its own, such as a parametrizer, reaches
                    // the runtime through the entities that resolve it.
                    if is_schedulable_model(desired_node.config.as_ref()) {
                        entities.push(desired_node.identity());
                    }
                    updates.extend(aspects.dynamic_updates().iter().cloned());
                }
                QuiesceLevel::DomainPause => return Self::Rebuild,
            }
        }
        // A schedulable node `desired` no longer holds is dropped, which pauses and drains nothing:
        // every node destroys its runtime in place before it applies this delta.

        if entities.is_empty() && reassignments.is_empty() && replica_changes.is_empty() {
            // The schedules still differ somewhere the runtime does not execute, such as a
            // placement definition. Publishing it keeps the stored schedule truthful.
            return Self::Dynamic(updates);
        }
        Self::EntitySwap {
            entities: SortedSet::from_unsorted(entities).into_vec(),
            reassignments: SortedSet::from_unsorted(reassignments).into_vec(),
            replica_changes: SortedSet::from_unsorted(replica_changes).into_vec(),
            dynamic_updates: updates,
        }
    }

    /// Whether `client` can reload its mounted resource version live on running emitters without
    /// pausing and rebuilding the domain. Clients used by ingestors still require a domain pause
    /// and rebuild so their source sessions restart against the new mount.
    fn client_supports_live_mount_reload(
        existing: &DomainSchedule,
        desired: &DomainSchedule,
        client: &ClientName,
    ) -> bool {
        models_support_live_client_mount_reload(
            existing
                .nodes
                .values()
                .chain(desired.nodes.values())
                .map(|node| node.config.as_ref()),
            client,
        )
    }

    /// Whether `aspects` change what a record a correlator saved while it waited means: the relays
    /// of its sides, how it chooses a partner, or the materialized relays its records observe. They
    /// join the correlator's fingerprint beside its key, so the entity swap that changes them
    /// replaces the fingerprint too.
    fn redefines_waiting_records(kind: ModelKind, aspects: &ModelChangeAspects) -> bool {
        kind == ModelKind::Correlator
            && aspects.aspects().iter().any(|aspect| {
                matches!(
                    aspect,
                    ModelChangeAspect::ProcessorInputs
                        | ModelChangeAspect::ProcessorMaterializedState
                        | ModelChangeAspect::CorrelatorMatchPolicy
                )
            })
    }

    fn is_coordinated_wasm_reset(
        existing: &nervix_models::ScheduledUnit,
        desired: &nervix_models::ScheduledUnit,
    ) -> bool {
        let Some(reset) = desired.wasm_state_reset.as_ref() else {
            return false;
        };
        if reset.phase() != WasmStateResetPhase::Publishing
            || existing
                .wasm_state_reset
                .as_ref()
                .is_some_and(|current| current.request() == reset.request())
        {
            return false;
        }
        let (Some(existing_generations), Some(desired_generations)) = (
            existing.wasm_state_generations.as_ref(),
            desired.wasm_state_generations.as_ref(),
        ) else {
            return false;
        };
        let mut expected = existing_generations.clone();
        let generation = expected.begin_reset(reset.scope());
        &expected == desired_generations && generation == reset.generation()
    }

    /// How much of a running domain the change pauses. A unit that only gains or loses replicas goes
    /// on running, and each cluster node starts or stops following it without a pause.
    pub(crate) const fn quiesce_level(&self) -> QuiesceLevel {
        match self {
            Self::Unchanged | Self::Dynamic(_) => QuiesceLevel::Dynamic,
            Self::EntitySwap {
                entities,
                reassignments,
                ..
            } => {
                if entities.is_empty() && reassignments.is_empty() {
                    QuiesceLevel::Dynamic
                } else {
                    QuiesceLevel::EntityPause
                }
            }
            Self::Rebuild => QuiesceLevel::DomainPause,
        }
    }

    /// Every entity that the change replaces, or that has a unit running elsewhere afterwards.
    pub(crate) fn entity_gate_entities(&self) -> Vec<NodeRef> {
        let Self::EntitySwap {
            entities,
            reassignments,
            ..
        } = self
        else {
            return Vec::new();
        };
        SortedSet::from_unsorted(
            entities
                .iter()
                .cloned()
                .chain(reassignments.iter().map(|unit| unit.node.clone()))
                .collect(),
        )
        .into_vec()
    }

    /// Whether the change replaces no entity, and every unit that runs elsewhere afterwards is one of
    /// `moved`.
    pub(crate) fn only_moves(&self, moved: &BTreeSet<NodeUnitRef>) -> bool {
        match self {
            Self::EntitySwap {
                entities,
                reassignments,
                ..
            } => entities.is_empty() && reassignments.iter().all(|unit| moved.contains(unit)),
            Self::Unchanged | Self::Dynamic(_) | Self::Rebuild => false,
        }
    }

    /// Every node of `schedule` that keeps state per key in a unit of one of `parametrizers`: each
    /// deduplicator, window and WASM processor the parametrizers divide, and each materialized
    /// relay they parametrize.
    fn keyed_entities(
        schedule: &DomainSchedule,
        parametrizers: &BTreeSet<ParametrizerName>,
    ) -> BTreeSet<NodeRef> {
        let mut entities = BTreeSet::new();
        if parametrizers.is_empty() {
            return entities;
        }
        for node in schedule.nodes.values() {
            let Some(parametrizer) = node.partition_parametrizer() else {
                continue;
            };
            if parametrizers.contains(parametrizer) && node.keeps_state_per_key() {
                entities.insert(node.identity());
            }
        }
        entities
    }

    /// Every entity of `schedule` a change of the partition epochs of `parametrizers` replaces:
    /// each relay they parametrize, each node they divide into units, and each node that reads rows
    /// from one of those relays, reads its materialized state or writes rows into it, whichever way
    /// it writes them.
    fn repartitioned_entities(
        schedule: &DomainSchedule,
        parametrizers: &BTreeSet<ParametrizerName>,
    ) -> BTreeSet<NodeRef> {
        let mut entities = BTreeSet::new();
        if parametrizers.is_empty() {
            return entities;
        }
        let mut relays = BTreeSet::<RelayName>::new();
        for node in schedule.nodes.values() {
            let parametrizer = match node.resolved_parametrization.as_ref() {
                Some(parametrization) => parametrization.parametrizer(),
                None => None,
            };
            let Some(parametrizer) = parametrizer else {
                continue;
            };
            if !parametrizers.contains(parametrizer) {
                continue;
            }
            if node.kind() == ModelKind::Relay {
                relays.insert(RelayName::from(&node.identifier));
                entities.insert(node.identity());
            } else if node.partition_parametrizer().is_some() {
                entities.insert(node.identity());
            }
        }
        for node in schedule.nodes.values() {
            let access = node.config.relay_access();
            let mut reaches = false;
            for relay in &access.record_inputs {
                if relays.contains(*relay) {
                    reaches = true;
                }
            }
            for read in &access.state_reads {
                if relays.contains(read.relay) {
                    reaches = true;
                }
            }
            for write in &access.writes {
                if relays.contains(write.relay) {
                    reaches = true;
                }
            }
            if reaches {
                entities.insert(node.identity());
            }
        }
        entities
    }

    /// Whether two resolutions name the same parametrizer with the same key schema, whatever
    /// partition count each places keys by.
    fn same_parametrization_apart_from_partitions(
        existing: Option<&ResolvedParametrization>,
        desired: Option<&ResolvedParametrization>,
    ) -> bool {
        match (existing, desired) {
            (Some(existing), Some(desired)) => existing.same_key_as(desired),
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        }
    }

    fn same_schedule_residue(
        existing: &ScheduledNode,
        desired: &ScheduledNode,
        allowed: ScheduleResidueChanges,
    ) -> bool {
        let ScheduleResidueChanges {
            schema_fingerprint: allow_schema_fingerprint_change,
            model_derived: allow_model_derived_residue_change,
            ingestor_schedule: allow_ingestor_schedule_residue_change,
            partitions: allow_partition_change,
        } = allowed;
        let ScheduledNode {
            identifier: existing_identifier,
            resolved_parametrization: existing_resolved_parametrization,
            schema_fingerprint: existing_schema_fingerprint,
            ..
        } = existing;
        let ScheduledNode {
            identifier: desired_identifier,
            resolved_parametrization: desired_resolved_parametrization,
            schema_fingerprint: desired_schema_fingerprint,
            ..
        } = desired;

        if existing_identifier != desired_identifier || existing.kind() != desired.kind() {
            return false;
        }
        if allow_ingestor_schedule_residue_change {
            return true;
        }

        if !allow_model_derived_residue_change {
            let resolved_parametrization_matches = if allow_partition_change {
                Self::same_parametrization_apart_from_partitions(
                    existing_resolved_parametrization.as_ref(),
                    desired_resolved_parametrization.as_ref(),
                )
            } else {
                existing_resolved_parametrization == desired_resolved_parametrization
            };
            if !resolved_parametrization_matches {
                return false;
            }

            if !allow_schema_fingerprint_change {
                let schema_fingerprint_matches =
                    existing_schema_fingerprint == desired_schema_fingerprint;
                if !schema_fingerprint_matches {
                    return false;
                }
            }
        }

        true
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, num::NonZeroUsize};

    use nervix_models::{
        AckMode, ClusterNodeName, CommandExecutionReference, CreateEmitter, CreateIngestor,
        CreateJunction, CreatePlacement, CreateRelay, CreateVhost, CreateWasmProcessor, DomainName,
        DynamicModelUpdate, EmitterEntity, EndpointIngestMode, Expression, FlushPolicy,
        HttpEndpointIngestor, HttpIngestor, IngestorEntity, Literal, Model, ModelKind,
        NodeParametrization, NodePlacement, NodeRef, NodeSchedule, NodeUnitRef, PlacementPolicy,
        ProcessorInputs, ProcessorOutput, ProcessorOutputs, QuiesceLevel, RelayParametrization,
        ResolvedParametrization, RetryPolicy, RouteConstruction, RouteParametrization,
        ScheduledDomain, SchemaFingerprint, VhostTlsResource, WasmProcessorLimits,
        WasmStateResetScope, ZeroMqEmitter, ZeroMqPushEmitter,
    };
    use nonzero_ext::nonzero;

    use super::ScheduleDelta;

    fn named<N>(raw: &str) -> N
    where
        N: for<'a> TryFrom<&'a str>,
        for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
    {
        N::try_from(raw).expect("valid name")
    }

    fn push_scheduled(scheduled: &mut ScheduledDomain, node: NodeSchedule) {
        scheduled.placement.place(node.identity(), node.placement);
        scheduled
            .schedule
            .nodes
            .insert(node.node.identity(), node.node);
    }

    fn first_scheduled(scheduled: ScheduledDomain) -> NodeSchedule {
        scheduled
            .nodes()
            .next()
            .expect("fixture schedule must contain a node")
            .cloned()
    }

    /// Where the units of the domain's first node run, to place them elsewhere.
    fn first_placement(scheduled: &mut ScheduledDomain) -> &mut NodePlacement {
        let first = scheduled.schedule.nodes[0].identity();
        scheduled
            .placement
            .of_mut(&first)
            .expect("the fixture's first node has units")
    }

    /// Places every unit of the domain's first node on `owner` alone.
    fn move_first(scheduled: &mut ScheduledDomain, owner: &str) {
        let owner = ClusterNodeName::parse(owner).expect("valid name");
        first_placement(scheduled).place_every_unit(Some(owner.clone()), vec![owner]);
    }

    /// The domain of one relay, whose unit `owner` runs and every one of `assigned` keeps.
    fn relay_placed(owner: Option<&str>, assigned: &[&str]) -> ScheduledDomain {
        let mut nodes = Vec::<ClusterNodeName>::new();
        for node in assigned {
            nodes.push(named(node));
        }
        let mut scheduled = schedule(nonzero!(1usize));
        first_placement(&mut scheduled).place_every_unit(owner.map(named), nodes);
        scheduled
    }

    /// The unit of the relay that `relay_placed` places.
    fn relay_unit() -> NodeUnitRef {
        NodeUnitRef::new(
            NodeRef {
                kind: ModelKind::Relay,
                identifier: named("events"),
            },
            nervix_models::Unit::SINGLE,
        )
    }

    fn placement_node(policy: PlacementPolicy) -> NodeSchedule {
        NodeSchedule::new(
            Model::Placement(
                CreatePlacement::new(
                    named("keep_local"),
                    vec![named("event_source")],
                    vec![named("events")],
                    policy,
                    Some(nonzero!(1u64)),
                )
                .expect("valid placement"),
            ),
            SchemaFingerprint::from_digest([1; 32]),
        )
    }

    fn schedule(capacity: NonZeroUsize) -> ScheduledDomain {
        ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![
                NodeSchedule::new(
                    Model::Relay(CreateRelay {
                        labels: Default::default(),
                        memory_request: None,
                        name: named("events"),
                        schema: named("event"),
                        buffer: capacity,
                        parametrization: RelayParametrization::unparametrized(),
                        materialized_state: None,
                    }),
                    SchemaFingerprint::from_digest([1; 32]),
                )
                .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
                .placed_on(
                    Some(ClusterNodeName::parse("node-1").expect("valid name")),
                    vec![ClusterNodeName::parse("node-1").expect("valid name")],
                ),
            ],
            Vec::new(),
        )
    }

    fn ingestor_schedule(endpoint: &str) -> ScheduledDomain {
        ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![
                NodeSchedule::new(
                    Model::Ingestor(CreateIngestor {
                        labels: Default::default(),
                        memory_request: None,
                        name: named("event_source"),
                        output_routes: ProcessorOutputs::new(vec![ProcessorOutput {
                            relay: named("events"),
                            construction: RouteConstruction::default(),
                            flush_policy: Some(FlushPolicy::Immediate),
                            error_arms: nervix_models::ErrorArms::NONE,
                            parametrization: Some(RouteParametrization::Unparametrized),
                        }]),
                        input: nervix_models::IngestorInput::Transport(
                            nervix_models::TransportIngestorInput {
                                source: IngestorEntity::Http(HttpIngestor::Endpoint(
                                    HttpEndpointIngestor {
                                        endpoint: named(endpoint),
                                        mode: EndpointIngestMode::NoAck,
                                        quiesce: nervix_models::IngestQuiesceMode::EndpointBuffer {
                                            max_size: "1MiB".to_string(),
                                            response:
                                                nervix_models::EndpointPauseResponse::Immediate,
                                        },
                                    },
                                )),
                                codec: named("event_codec"),
                            },
                        ),
                        timestamp_source: None,
                        error_arms: nervix_models::ErrorArms::NONE,
                        filter_where: None,
                    }),
                    SchemaFingerprint::from_digest([1; 32]),
                )
                .placed_on(
                    Some(ClusterNodeName::parse("node-1").expect("valid name")),
                    vec![ClusterNodeName::parse("node-1").expect("valid name")],
                ),
            ],
            Vec::new(),
        )
    }

    fn wasm_processor_schedule(owner: &str) -> ScheduledDomain {
        ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![
                NodeSchedule::new(
                    Model::WasmProcessor(CreateWasmProcessor {
                        labels: Default::default(),
                        memory_request: None,
                        name: named("counting_guest"),
                        from: ProcessorInputs::single(named("events")),
                        output_routes: ProcessorOutputs::single(named("counted_events")),
                        parametrized_by: NodeParametrization::unparametrized(),
                        resource: named("counting_bundle"),
                        resource_version: 1,
                        file: "processors/counting.wasm".to_string(),
                        limits: WasmProcessorLimits {
                            max_fuel: nonzero!(1_000_000u64),
                            max_memory_bytes: nonzero!(67_108_864u64),
                            max_table_elements: 4_096,
                        },
                        error_arms: nervix_models::ErrorArms::NONE,
                        rejected_state_policy: Default::default(),
                        mode: AckMode::Attached,
                        filter_where: None,
                        materialized_state: Vec::new(),
                    }),
                    SchemaFingerprint::from_digest([1; 32]),
                )
                .placed_on(
                    Some(ClusterNodeName::parse(owner).expect("valid name")),
                    vec![
                        ClusterNodeName::parse("node-1").expect("valid name"),
                        ClusterNodeName::parse("node-2").expect("valid name"),
                    ],
                ),
            ],
            Vec::new(),
        )
    }

    fn wasm_processor_ref() -> NodeRef {
        NodeRef {
            kind: ModelKind::WasmProcessor,
            identifier: named("counting_guest"),
        }
    }

    #[test]
    fn unchanged_schedule_has_no_apply_work() {
        let existing = schedule(nonzero!(1usize));
        assert_eq!(
            ScheduleDelta::classify(&existing, &existing),
            ScheduleDelta::Unchanged
        );
    }

    #[test]
    fn control_plane_only_schedule_appearance_and_disappearance_are_dynamic() {
        let control_plane_only = ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![placement_node(PlacementPolicy::PreferColocation)],
            Vec::new(),
        );

        assert_eq!(
            ScheduleDelta::between(None, Some(&control_plane_only)),
            ScheduleDelta::Dynamic(Vec::new())
        );
        assert_eq!(
            ScheduleDelta::between(Some(&control_plane_only), None),
            ScheduleDelta::Dynamic(Vec::new())
        );
    }

    #[test]
    fn executable_schedule_appearance_and_disappearance_rebuild() {
        let executable = schedule(nonzero!(1usize));

        assert_eq!(
            ScheduleDelta::between(None, Some(&executable)),
            ScheduleDelta::Rebuild
        );
        assert_eq!(
            ScheduleDelta::between(Some(&executable), None),
            ScheduleDelta::Rebuild
        );
    }

    #[test]
    fn relay_capacity_is_a_dynamic_delta() {
        let existing = schedule(nonzero!(1usize));
        let desired = schedule(nonzero!(5usize));
        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::RelayCapacity {
                relay: named("events"),
                capacity: nonzero!(5usize),
            }])
        );
    }

    /// The relay schedule with the endpoint ingestor of [`ingestor_schedule`] beside it.
    fn relay_and_ingestor_schedule(capacity: NonZeroUsize) -> ScheduledDomain {
        let mut schedule = schedule(capacity);
        push_scheduled(&mut schedule, first_scheduled(ingestor_schedule("intake")));
        schedule
    }

    #[test]
    fn a_dropped_node_is_removed_in_place_without_rebuilding_the_domain() {
        let existing = relay_and_ingestor_schedule(nonzero!(1usize));
        let desired = schedule(nonzero!(1usize));

        let delta = ScheduleDelta::classify(&existing, &desired);

        assert_eq!(delta, ScheduleDelta::Dynamic(Vec::new()));
        assert_eq!(delta.quiesce_level(), QuiesceLevel::Dynamic);
    }

    #[test]
    fn a_drop_keeps_the_delta_of_the_changes_beside_it() {
        let existing = relay_and_ingestor_schedule(nonzero!(1usize));
        let desired = schedule(nonzero!(5usize));

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::RelayCapacity {
                relay: named("events"),
                capacity: nonzero!(5usize),
            }])
        );
    }

    #[test]
    fn a_tls_version_change_is_a_dynamic_listener_refresh_while_another_bundle_rebuilds() {
        fn vhost_schedule(resource: &str, version: u64) -> ScheduledDomain {
            ScheduledDomain::new(
                DomainName::parse("testing").expect("valid domain"),
                vec![NodeSchedule::new(
                    Model::Vhost(CreateVhost {
                        labels: Default::default(),
                        name: named("edge"),
                        hostnames: vec!["edge.example.com".to_string()],
                        tls: Some(VhostTlsResource {
                            resource: named(resource),
                            version,
                        }),
                    }),
                    SchemaFingerprint::from_digest([1; 32]),
                )],
                Vec::new(),
            )
        }

        let existing = vhost_schedule("edge_tls", 1);
        let rotated = vhost_schedule("edge_tls", 2);
        let delta = ScheduleDelta::classify(&existing, &rotated);
        assert_eq!(
            delta,
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::VhostTlsVersion {
                vhost: named("edge"),
            }])
        );
        assert_eq!(delta.quiesce_level(), QuiesceLevel::Dynamic);
        assert_eq!(
            ScheduleDelta::classify(&existing, &vhost_schedule("other_tls", 1)),
            ScheduleDelta::Rebuild
        );
    }

    #[test]
    fn a_client_mount_version_change_is_dynamic_unless_an_ingestor_uses_the_client() {
        use nervix_models::{
            ClientConfig, ClientConfigEntry, ClientResourceMount, CreateClientHttp,
        };

        let http_client = |resource: &str, version: u64, endpoint: &str| {
            NodeSchedule::new(
                Model::ClientHttp(CreateClientHttp {
                    labels: Default::default(),
                    name: named("api"),
                    max_requests: None,
                    mount: Some(ClientResourceMount {
                        resource: named(resource),
                        version,
                    }),
                    config: ClientConfig::from(vec![ClientConfigEntry {
                        key: "endpoint".to_string(),
                        value: endpoint.to_string(),
                    }]),
                }),
                SchemaFingerprint::from_digest([1; 32]),
            )
        };
        let domain_with = |nodes: Vec<NodeSchedule>| {
            ScheduledDomain::new(
                DomainName::parse("testing").expect("valid domain"),
                nodes,
                Vec::new(),
            )
        };

        let existing = domain_with(vec![http_client("api_auth", 1, "https://api.example")]);
        let rotated = domain_with(vec![http_client("api_auth", 2, "https://api.example")]);
        let delta = ScheduleDelta::classify(&existing, &rotated);
        assert_eq!(
            delta,
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::ClientMountVersion {
                client: named("api"),
            }])
        );
        assert_eq!(delta.quiesce_level(), QuiesceLevel::Dynamic);
        assert_eq!(
            ScheduleDelta::classify(
                &existing,
                &domain_with(vec![http_client("other_auth", 1, "https://api.example")]),
            ),
            ScheduleDelta::Rebuild
        );
        assert_eq!(
            ScheduleDelta::classify(
                &existing,
                &domain_with(vec![http_client("api_auth", 2, "https://next.example")]),
            ),
            ScheduleDelta::Rebuild
        );

        let ingestor_model = Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named("poller"),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput {
                relay: named("events"),
                construction: RouteConstruction::default(),
                flush_policy: Some(FlushPolicy::Immediate),
                error_arms: nervix_models::ErrorArms::NONE,
                parametrization: Some(RouteParametrization::Unparametrized),
            }]),
            input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source: IngestorEntity::Http(HttpIngestor::Request(
                    nervix_models::HttpRequestIngestor {
                        client: named("api"),
                        method: "GET".to_string(),
                        headers: Vec::new(),
                        max_body_size: None,
                        responses: nervix_models::HttpResponseRules {
                            body: None,
                            arms: vec![nervix_models::HttpResponseArm {
                                statuses: vec![nervix_models::HttpStatusPattern::Hundred(2)],
                                condition: None,
                                outcome: nervix_models::HttpResponseOutcome::Ok,
                            }],
                            any: nervix_models::HttpResponseOutcome::Retry,
                        },
                        every: nervix_models::DomainClockPeriod::from_nanos(nonzero!(
                            1_000_000_000u64
                        )),
                        mode: nervix_models::HttpRequestIngestMode::NoAck,
                        quiesce: nervix_models::IngestQuiesceMode::Suspend,
                    },
                )),
                codec: named("events_codec"),
            }),
            timestamp_source: None,
            error_arms: nervix_models::ErrorArms::NONE,
            filter_where: None,
        });
        let ingestor = NodeSchedule::new(ingestor_model, SchemaFingerprint::from_digest([2; 32]));
        let with_ingestor_v1 = domain_with(vec![
            http_client("api_auth", 1, "https://api.example"),
            ingestor.clone(),
        ]);
        let with_ingestor_v2 = domain_with(vec![
            http_client("api_auth", 2, "https://api.example"),
            ingestor,
        ]);
        assert_eq!(
            ScheduleDelta::classify(&with_ingestor_v1, &with_ingestor_v2),
            ScheduleDelta::Rebuild,
            "a client referenced by an ingestor still pauses and rebuilds the domain"
        );
    }

    #[test]
    fn schema_and_schedule_residue_changes_rebuild() {
        let existing = schedule(nonzero!(1usize));
        let mut schema_change = schedule(nonzero!(1usize));
        let Model::Relay(relay) = schema_change.schedule.nodes[0].config.as_mut() else {
            panic!("test node should contain a relay");
        };
        relay.schema = named("event_v2");
        assert_eq!(
            ScheduleDelta::classify(&existing, &schema_change),
            ScheduleDelta::Rebuild
        );

        let mut fingerprint_change = schedule(nonzero!(1usize));
        fingerprint_change.schedule.nodes[0].schema_fingerprint =
            SchemaFingerprint::from_digest([2; 32]);
        assert_eq!(
            ScheduleDelta::classify(&existing, &fingerprint_change),
            ScheduleDelta::Rebuild
        );
    }

    /// The owner of a partition keeps its branches in the order of their keys for as long as it runs,
    /// so an owner may never go on under another key.
    #[test]
    fn a_change_of_a_branch_key_rebuilds_the_domain() {
        let text = |name: &str| nervix_models::SchemaField {
            name: named(name),
            ty: nervix_models::ParseAsType::String,
            optional: false,
            sensitive: false,
        };
        let keyed_by = |fields: Vec<nervix_models::SchemaField>| {
            let key = nervix_models::CreateSchema {
                labels: Default::default(),
                name: named("customer_key"),
                fields,
            };
            let parametrizer = nervix_models::CreateParametrizer {
                labels: Default::default(),
                name: named("by_customer"),
                schema: key.name.clone(),
                ttl: "1h".to_string(),
                partitions: nervix_models::ParametrizerPartitions::ONE,
                max_branches: nonzero!(64u64),
            };
            let node = ClusterNodeName::parse("node-1").expect("valid name");
            ScheduledDomain::new(
                DomainName::parse("testing").expect("valid domain"),
                vec![
                    NodeSchedule::new(
                        Model::Parametrizer(parametrizer),
                        SchemaFingerprint::from_digest([1; 32]),
                    )
                    .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
                        named("by_customer"),
                        key,
                        nervix_models::ResolvedParametrizerPartitions::ONE,
                    )))
                    .placed_on(Some(node.clone()), vec![node]),
                ],
                Vec::new(),
            )
        };

        let declared = keyed_by(vec![text("tenant"), text("area")]);
        assert_eq!(
            ScheduleDelta::classify(&declared, &keyed_by(vec![text("tenant"), text("area")])),
            ScheduleDelta::Unchanged
        );
        // The same fields in another order sort the branches another way.
        for changed in [vec![text("area"), text("tenant")], vec![text("tenant")]] {
            assert_eq!(
                ScheduleDelta::classify(&declared, &keyed_by(changed)),
                ScheduleDelta::Rebuild
            );
        }
    }

    #[test]
    fn junction_filter_is_dynamic_and_attachment_changes_swap_the_entity() {
        let junction = CreateJunction {
            labels: Default::default(),
            memory_request: None,
            name: named("route_events"),
            from: ProcessorInputs::single(named("incoming")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("outgoing"),
                FlushPolicy::Each {
                    interval: "100ms".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            parametrized_by: NodeParametrization::unparametrized(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        };
        let existing = ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![
                NodeSchedule::new(
                    Model::Junction(junction.clone()),
                    SchemaFingerprint::from_digest([1; 32]),
                )
                .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
                .placed_on(
                    Some(ClusterNodeName::parse("node-1").expect("valid name")),
                    vec![ClusterNodeName::parse("node-1").expect("valid name")],
                ),
            ],
            Vec::new(),
        );
        let mut dynamic_config = junction;
        dynamic_config.filter_where = Some(Expression::Literal(Literal::Bool(true)));
        let mut desired = existing.clone();
        *desired.schedule.nodes[0].config = Model::Junction(dynamic_config);
        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::Processor {
                kind: ModelKind::Junction,
                processor: named("route_events"),
            }])
        );

        let mut structural = existing.clone();
        let Model::Junction(config) = structural.schedule.nodes[0].config.as_mut() else {
            panic!("test node should contain a junction");
        };
        config.mode = AckMode::Detached;
        assert_eq!(
            ScheduleDelta::classify(&existing, &structural),
            ScheduleDelta::EntitySwap {
                entities: vec![NodeRef {
                    kind: ModelKind::Junction,
                    identifier: named("route_events"),
                }],
                reassignments: Vec::new(),
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    #[test]
    fn ingestor_changes_swap_even_when_schedule_placement_residue_changes() {
        let existing = ingestor_schedule("ingress_a");
        let mut desired = ingestor_schedule("ingress_b");
        desired.schedule.nodes[0].schema_fingerprint = SchemaFingerprint::from_digest([2; 32]);
        move_first(&mut desired, "node-2");

        let ScheduleDelta::EntitySwap {
            entities,
            reassignments,
            replica_changes,
            dynamic_updates,
        } = ScheduleDelta::classify(&existing, &desired)
        else {
            panic!("ingestor changes should use entity swap");
        };
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0].kind, ModelKind::Ingestor);
        assert_eq!(entities[0].identifier, named("event_source"));
        assert_eq!(
            reassignments,
            entities
                .into_iter()
                .map(|node| NodeUnitRef::new(node, nervix_models::Unit::SINGLE))
                .collect::<Vec<_>>()
        );
        assert!(replica_changes.is_empty());
        assert!(dynamic_updates.is_empty());
    }

    #[test]
    fn emitter_flush_is_dynamic_and_client_changes_swap_despite_fingerprint_changes() {
        let emitter = CreateEmitter {
            labels: Default::default(),
            memory_request: None,
            instances: nervix_models::EmitterInstances::ONE,
            name: named("event_emitter"),
            from: nervix_models::ProcessorInputs::single(named("events")),
            body: nervix_models::EmitterBody::Codec {
                codec: named("event_codec"),
            },
            envelope: Box::new(nervix_models::EmitterEnvelope::default()),
            connector: Box::new(EmitterEntity::ZeroMq(ZeroMqEmitter::Push(
                ZeroMqPushEmitter {
                    mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                        retry_policy: nervix_models::EmitterRetryPolicy {
                            pacing: RetryPolicy {
                                backoff: "250ms".to_string(),
                                max_backoff: "30s".to_string(),
                            },
                            give_up_after: None,
                            lost_in_flight: None,
                        },
                    },
                    client: named("emitter_a"),
                },
            ))),
            batch: None,
            flush_policy: FlushPolicy::Each {
                interval: "30s".to_string(),
                max_batch_size: "1MiB".to_string(),
            },
            error_arms: nervix_models::ErrorArms::NONE,
            mode: AckMode::Attached,
            construction: RouteConstruction::default(),
            materialized_state: Vec::new(),
        };
        let existing = ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![
                NodeSchedule::new(
                    Model::Emitter(emitter.clone()),
                    SchemaFingerprint::from_digest([1; 32]),
                )
                .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
                .placed_on(
                    Some(ClusterNodeName::parse("node-1").expect("valid name")),
                    vec![ClusterNodeName::parse("node-1").expect("valid name")],
                ),
            ],
            Vec::new(),
        );

        let mut dynamic_emitter = emitter.clone();
        dynamic_emitter.flush_policy = FlushPolicy::Immediate;
        let mut dynamic = existing.clone();
        *dynamic.schedule.nodes[0].config = Model::Emitter(dynamic_emitter.clone());
        assert_eq!(
            ScheduleDelta::classify(&existing, &dynamic),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::Emitter {
                emitter: named("event_emitter"),
                config: Box::new(dynamic_emitter),
            }])
        );

        let mut swapped_emitter = emitter;
        swapped_emitter.connector = Box::new(EmitterEntity::ZeroMq(ZeroMqEmitter::Push(
            ZeroMqPushEmitter {
                mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: nervix_models::RetryPolicy {
                            backoff: "250ms".to_string(),
                            max_backoff: "30s".to_string(),
                        },
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("emitter_b"),
            },
        )));
        let mut swapped = existing.clone();
        *swapped.schedule.nodes[0].config = Model::Emitter(swapped_emitter);
        swapped.schedule.nodes[0].schema_fingerprint = SchemaFingerprint::from_digest([2; 32]);
        assert_eq!(
            ScheduleDelta::classify(&existing, &swapped),
            ScheduleDelta::EntitySwap {
                entities: vec![NodeRef {
                    kind: ModelKind::Emitter,
                    identifier: named("event_emitter"),
                }],
                reassignments: Vec::new(),
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    /// A reorderer whose key names another key schema replaces its fingerprint with its key in an
    /// entity swap, while a fingerprint that moves under an unchanged key still rebuilds.
    #[test]
    fn a_reorderer_key_on_another_schema_swaps_the_entity_despite_its_fingerprint() {
        let key = |schema: &str, field: &str| nervix_models::ProcessorKey {
            schema: named(schema),
            inherit: Some(nervix_models::Inheritance::Fields(vec![
                nervix_models::InheritedField {
                    field: named(field),
                    leak_sensitive: false,
                },
            ])),
            assignments: Vec::new(),
        };
        let reorderer = nervix_models::CreateReorderer {
            labels: Default::default(),
            memory_request: None,
            name: named("order_events"),
            from: ProcessorInputs::single(named("incoming")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("outgoing"))]),
            parametrized_by: NodeParametrization::unparametrized(),
            order_by: key("primary_order", "primary_key"),
            max_time: "1h".to_string(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        };
        let existing = ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![
                NodeSchedule::new(
                    Model::Reorderer(reorderer.clone()),
                    SchemaFingerprint::from_digest([1; 32]),
                )
                .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
                .placed_on(
                    Some(ClusterNodeName::parse("node-1").expect("valid name")),
                    vec![ClusterNodeName::parse("node-1").expect("valid name")],
                ),
            ],
            Vec::new(),
        );

        let mut rekeyed = reorderer.clone();
        rekeyed.order_by = key("secondary_order", "secondary_key");
        let mut swapped = existing.clone();
        *swapped.schedule.nodes[0].config = Model::Reorderer(rekeyed);
        swapped.schedule.nodes[0].schema_fingerprint = SchemaFingerprint::from_digest([2; 32]);
        assert_eq!(
            ScheduleDelta::classify(&existing, &swapped),
            ScheduleDelta::EntitySwap {
                entities: vec![NodeRef {
                    kind: ModelKind::Reorderer,
                    identifier: named("order_events"),
                }],
                reassignments: Vec::new(),
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );

        let mut moved = existing.clone();
        moved.schedule.nodes[0].schema_fingerprint = SchemaFingerprint::from_digest([2; 32]);
        assert_eq!(
            ScheduleDelta::classify(&existing, &moved),
            ScheduleDelta::Rebuild
        );
    }

    /// A correlator's sides, key, match policy and observed relays give its saved records their
    /// meaning, so a change of any of them replaces its fingerprint in an entity swap. A
    /// fingerprint that moves beside another change of the correlator still rebuilds.
    #[test]
    fn a_redefined_correlator_swaps_the_entity_despite_its_fingerprint() {
        let key = |field: &str| nervix_models::KeyConstruction {
            inherit: Some(nervix_models::Inheritance::Fields(vec![
                nervix_models::InheritedField {
                    field: named(field),
                    leak_sensitive: false,
                },
            ])),
            assignments: Vec::new(),
        };
        let correlator = nervix_models::CreateCorrelator {
            labels: Default::default(),
            memory_request: None,
            name: named("match_events"),
            left: ProcessorInputs::single(named("orders")),
            right: ProcessorInputs::single(named("payments")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("matched"))]),
            parametrized_by: NodeParametrization::unparametrized(),
            correlate_by: nervix_models::CorrelationKey {
                schema: named("order_key"),
                left: key("order_id"),
                right: key("order_id"),
            },
            match_policy: nervix_models::CorrelatorMatchPolicy::Earliest,
            max_time: "1h".to_string(),
            timeout_policy: nervix_models::CorrelationTimeoutPolicy {
                left: nervix_models::CorrelationTimeoutAction::Drop,
                right: nervix_models::CorrelationTimeoutAction::Drop,
            },
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        };
        let existing = ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![
                NodeSchedule::new(
                    Model::Correlator(correlator.clone()),
                    SchemaFingerprint::from_digest([1; 32]),
                )
                .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
                .placed_on(
                    Some(ClusterNodeName::parse("node-1").expect("valid name")),
                    vec![ClusterNodeName::parse("node-1").expect("valid name")],
                ),
            ],
            Vec::new(),
        );
        let classify = |change: &dyn Fn(&mut nervix_models::CreateCorrelator)| {
            let mut redefined = correlator.clone();
            change(&mut redefined);
            let mut desired = existing.clone();
            *desired.schedule.nodes[0].config = Model::Correlator(redefined);
            desired.schedule.nodes[0].schema_fingerprint = SchemaFingerprint::from_digest([2; 32]);
            ScheduleDelta::classify(&existing, &desired)
        };
        let swapped = ScheduleDelta::EntitySwap {
            entities: vec![NodeRef {
                kind: ModelKind::Correlator,
                identifier: named("match_events"),
            }],
            reassignments: Vec::new(),
            replica_changes: Vec::new(),
            dynamic_updates: Vec::new(),
        };

        assert_eq!(
            classify(&|correlator| correlator.correlate_by.schema = named("payment_key")),
            swapped
        );
        assert_eq!(
            classify(&|correlator| {
                std::mem::swap(&mut correlator.left, &mut correlator.right);
            }),
            swapped
        );
        assert_eq!(
            classify(&|correlator| {
                correlator.match_policy = nervix_models::CorrelatorMatchPolicy::Latest;
            }),
            swapped
        );
        assert_eq!(
            classify(&|correlator| {
                correlator.materialized_state = vec![nervix_models::MaterializedStateDependency {
                    relay: named("discounts"),
                    policy: nervix_models::MaterializedStatePolicy::RequiredSkip,
                }];
            }),
            swapped
        );
        assert_eq!(
            classify(&|correlator| correlator.max_time = "2h".to_string()),
            ScheduleDelta::Rebuild
        );
        assert_eq!(classify(&|_| {}), ScheduleDelta::Rebuild);
    }

    #[test]
    fn owner_change_alone_reassigns_without_a_rebuild() {
        let existing = ingestor_schedule("ingress_a");
        let mut desired = ingestor_schedule("ingress_a");
        move_first(&mut desired, "node-2");

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::EntitySwap {
                entities: Vec::new(),
                reassignments: vec![NodeUnitRef::new(
                    NodeRef {
                        kind: ModelKind::Ingestor,
                        identifier: named("event_source"),
                    },
                    nervix_models::Unit::SINGLE
                )],
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    /// Each cluster node an endpoint's ingestor is assigned to listens for it, so another set of
    /// them is another place where it runs.
    #[test]
    fn replica_set_change_alone_reassigns_without_a_rebuild() {
        let existing = ingestor_schedule("ingress_a");
        let mut desired = ingestor_schedule("ingress_a");
        first_placement(&mut desired)
            .single_unit_mut()
            .assigned_nodes = vec![
            ClusterNodeName::parse("node-1").expect("valid name"),
            ClusterNodeName::parse("node-3").expect("valid name"),
        ];

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::EntitySwap {
                entities: Vec::new(),
                reassignments: vec![NodeUnitRef::new(
                    NodeRef {
                        kind: ModelKind::Ingestor,
                        identifier: named("event_source"),
                    },
                    nervix_models::Unit::SINGLE
                )],
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    /// A unit that keeps its owner goes on running while a cluster node starts or stops following
    /// it, so neither a gate nor a move has anything to wait for.
    #[test]
    fn a_unit_that_keeps_its_owner_and_changes_its_replicas_pauses_nothing() {
        let alone = relay_placed(Some("node-1"), &["node-1"]);
        let followed = relay_placed(Some("node-1"), &["node-1", "node-2"]);

        for (existing, desired) in [(&alone, &followed), (&followed, &alone)] {
            let delta = ScheduleDelta::classify(existing, desired);
            assert_eq!(
                delta,
                ScheduleDelta::EntitySwap {
                    entities: Vec::new(),
                    reassignments: Vec::new(),
                    replica_changes: vec![relay_unit()],
                    dynamic_updates: Vec::new(),
                }
            );
            assert_eq!(delta.quiesce_level(), QuiesceLevel::Dynamic);
            assert_eq!(delta.entity_gate_entities(), Vec::new());
            assert!(delta.only_moves(&BTreeSet::new()));
        }
    }

    /// The replica takes the unit over, the owner is lost, or the unit gets its first owner: each of
    /// them starts the unit on a cluster node that did not run it.
    #[test]
    fn a_unit_that_runs_elsewhere_afterwards_is_a_reassignment_whatever_its_replicas_do() {
        let followed = relay_placed(Some("node-1"), &["node-1", "node-2"]);
        let taken_over = relay_placed(Some("node-2"), &["node-1", "node-2"]);
        let moved = relay_placed(Some("node-2"), &["node-2"]);
        let ownerless = relay_placed(None, &["node-1", "node-2"]);
        let waiting = relay_placed(None, &[]);

        for (existing, desired) in [
            (&followed, &taken_over),
            (&followed, &moved),
            (&followed, &ownerless),
            (&waiting, &followed),
        ] {
            let delta = ScheduleDelta::classify(existing, desired);
            assert_eq!(
                delta,
                ScheduleDelta::EntitySwap {
                    entities: Vec::new(),
                    reassignments: vec![relay_unit()],
                    replica_changes: Vec::new(),
                    dynamic_updates: Vec::new(),
                }
            );
            assert_eq!(delta.quiesce_level(), QuiesceLevel::EntityPause);
            assert_eq!(delta.entity_gate_entities(), vec![relay_unit().node]);
            assert!(!delta.only_moves(&BTreeSet::new()));
            assert!(delta.only_moves(&BTreeSet::from([relay_unit()])));
        }
    }

    #[test]
    fn adding_a_placement_only_applies_the_assignments_it_changes() {
        let existing = ingestor_schedule("ingress_a");
        let mut desired = ingestor_schedule("ingress_a");
        move_first(&mut desired, "node-2");
        push_scheduled(
            &mut desired,
            placement_node(PlacementPolicy::RequireColocation),
        );

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::EntitySwap {
                entities: Vec::new(),
                reassignments: vec![NodeUnitRef::new(
                    NodeRef {
                        kind: ModelKind::Ingestor,
                        identifier: named("event_source"),
                    },
                    nervix_models::Unit::SINGLE
                )],
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    #[test]
    fn a_placement_policy_change_only_applies_its_reassignments() {
        let mut existing = ingestor_schedule("ingress_a");
        push_scheduled(
            &mut existing,
            placement_node(PlacementPolicy::PreferColocation),
        );
        let mut desired = ingestor_schedule("ingress_a");
        move_first(&mut desired, "node-2");
        push_scheduled(
            &mut desired,
            placement_node(PlacementPolicy::RequireColocation),
        );

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::EntitySwap {
                entities: Vec::new(),
                reassignments: vec![NodeUnitRef::new(
                    NodeRef {
                        kind: ModelKind::Ingestor,
                        identifier: named("event_source"),
                    },
                    nervix_models::Unit::SINGLE
                )],
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    #[test]
    fn a_model_change_and_an_unrelated_move_apply_together() {
        let mut existing = schedule(nonzero!(1usize));
        push_scheduled(
            &mut existing,
            first_scheduled(ingestor_schedule("ingress_a")),
        );
        let mut desired = schedule(nonzero!(5usize));
        let mut moved = ingestor_schedule("ingress_a");
        move_first(&mut moved, "node-3");
        push_scheduled(&mut desired, first_scheduled(moved));

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::EntitySwap {
                entities: Vec::new(),
                reassignments: vec![NodeUnitRef::new(
                    NodeRef {
                        kind: ModelKind::Ingestor,
                        identifier: named("event_source"),
                    },
                    nervix_models::Unit::SINGLE
                )],
                replica_changes: Vec::new(),
                dynamic_updates: vec![DynamicModelUpdate::RelayCapacity {
                    relay: named("events"),
                    capacity: nonzero!(5usize),
                }],
            }
        );
    }

    #[test]
    fn a_guest_state_lifetime_change_swaps_the_processor_where_it_keeps_executing() {
        let existing = wasm_processor_schedule("node-1");
        let mut every_branch = wasm_processor_schedule("node-1");
        first_placement(&mut every_branch).begin_wasm_state_generation();
        let swap = ScheduleDelta::EntitySwap {
            entities: vec![wasm_processor_ref()],
            reassignments: Vec::new(),
            replica_changes: Vec::new(),
            dynamic_updates: Vec::new(),
        };

        assert_eq!(ScheduleDelta::classify(&existing, &every_branch), swap);
        assert_eq!(
            ScheduleDelta::classify(&every_branch, &every_branch),
            ScheduleDelta::Unchanged
        );
    }

    #[test]
    fn a_partition_guest_state_lifetime_change_swaps_without_a_single_unit() {
        let mut existing = wasm_processor_schedule("node-1");
        let units = &mut first_placement(&mut existing).units;
        let single = units
            .remove(&nervix_models::Unit::SINGLE)
            .expect("the fixture starts with one unit");
        units.insert(nervix_models::Unit::partition(0), single.clone());
        units.insert(nervix_models::Unit::partition(1), single);
        let mut desired = existing.clone();
        first_placement(&mut desired)
            .units
            .get_mut(&nervix_models::Unit::partition(1))
            .expect("the fixture schedules both partitions")
            .wasm_state_generations
            .as_mut()
            .expect("the processor has guest-state generations")
            .begin_every_branch();

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::EntitySwap {
                entities: vec![wasm_processor_ref()],
                reassignments: Vec::new(),
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    #[test]
    fn coordinated_reset_publication_and_readiness_are_dynamic_processor_updates() {
        let existing = wasm_processor_schedule("node-1");
        let mut publishing = existing.clone();
        let request = CommandExecutionReference::parse("reset-counting-guest")
            .expect("the reset reference must be valid");
        assert!(first_placement(&mut publishing).begin_wasm_state_reset(
            request.clone(),
            WasmStateResetScope::Unparametrized,
            nervix_models::WasmStateResetReason::Operator,
            None,
        ));
        let publishing_reset = first_placement(&mut publishing)
            .wasm_state_reset()
            .expect("the reset was published")
            .clone();

        assert_eq!(
            ScheduleDelta::classify(&existing, &publishing),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::WasmStateReset {
                processor: named("counting_guest"),
                reset: publishing_reset,
            }])
        );

        let mut ready = publishing.clone();
        assert!(first_placement(&mut ready).complete_wasm_state_reset(&request));
        let ready_reset = first_placement(&mut ready)
            .wasm_state_reset()
            .expect("the reset became ready")
            .clone();
        assert_eq!(
            ScheduleDelta::classify(&publishing, &ready),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::WasmStateReset {
                processor: named("counting_guest"),
                reset: ready_reset,
            }])
        );
    }

    #[test]
    fn an_owner_replacement_with_a_new_guest_state_lifetime_swaps_and_reassigns() {
        let existing = wasm_processor_schedule("node-1");
        let mut desired = wasm_processor_schedule("node-2");
        first_placement(&mut desired).begin_wasm_state_generation();

        assert_eq!(
            ScheduleDelta::classify(&existing, &desired),
            ScheduleDelta::EntitySwap {
                entities: vec![wasm_processor_ref()],
                reassignments: vec![NodeUnitRef::new(
                    wasm_processor_ref(),
                    nervix_models::Unit::SINGLE
                )],
                replica_changes: Vec::new(),
                dynamic_updates: Vec::new(),
            }
        );
    }

    /// One parametrizer of eight partitions with a materialized relay, which keeps state per key,
    /// and a plain relay beside it, both placed on one node, in partition epoch two.
    fn repartitioned_schedule(transition: bool) -> ScheduledDomain {
        let parametrizer = || named::<nervix_models::ParametrizerName>("by_tenant");
        let partitions = |count: u16| {
            nervix_models::ResolvedParametrizerPartitions::Direct(
                std::num::NonZeroU16::new(count).expect("test counts are positive"),
            )
        };
        let key_schema = nervix_models::CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: Vec::new(),
        };
        let node = || ClusterNodeName::parse("node-1").expect("valid name");
        let relay = |name: &str, materialized: bool| {
            NodeSchedule::new(
                Model::Relay(CreateRelay {
                    labels: Default::default(),
                    memory_request: None,
                    name: named(name),
                    schema: named("event"),
                    buffer: nonzero!(8usize),
                    parametrization: RelayParametrization::parametrized_by(parametrizer()),
                    materialized_state: materialized
                        .then_some(nervix_models::MaterializedRelayState::LastByTimestamp),
                }),
                SchemaFingerprint::from_digest([1; 32]),
            )
            .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
                parametrizer(),
                key_schema.clone(),
                partitions(8),
            )))
            .placed_on(Some(node()), vec![node()])
        };
        let epoch = nervix_models::ParametrizerPartitionEpoch {
            number: nervix_models::PartitionEpochNumber::FIRST.next(),
            partitions: partitions(8),
            transition: transition.then_some(nervix_models::PartitionTransition {
                previous: partitions(4),
            }),
        };
        ScheduledDomain::new(
            DomainName::parse("testing").expect("valid domain"),
            vec![relay("profiles", true), relay("events", false)],
            Vec::new(),
        )
        .with_partition_epochs(std::collections::BTreeMap::from([(parametrizer(), epoch)]))
    }

    #[test]
    fn a_retired_transition_retires_the_entities_that_keep_state_per_key_in_place() {
        let moving = repartitioned_schedule(true);
        let retired = repartitioned_schedule(false);
        assert_eq!(
            ScheduleDelta::classify(&moving, &retired),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::PartitionTransitionRetired {
                node: NodeRef::new(
                    ModelKind::Relay,
                    named::<nervix_models::ModelName>("profiles")
                ),
            }])
        );
        assert!(!ScheduleDelta::changes_a_partition_count(
            &moving.schedule,
            &retired.schedule
        ));
    }

    #[test]
    fn a_retired_shrinking_transition_ends_its_holding_units_without_a_rebuild() {
        let units = |count: u16| {
            (0..u32::from(count))
                .map(nervix_models::Unit::partition)
                .collect::<Vec<_>>()
        };
        let with_profile_units = |mut scheduled: ScheduledDomain, count: u16| {
            let profiles = NodeRef::new(
                ModelKind::Relay,
                named::<nervix_models::ModelName>("profiles"),
            );
            let node = scheduled
                .take_node(&profiles)
                .expect("the fixture schedules the materialized relay");
            let local = ClusterNodeName::parse("node-1").expect("valid name");
            let node = node
                .with_units(&units(count))
                .placed_on(Some(local.clone()), vec![local]);
            push_scheduled(&mut scheduled, node);
            scheduled
        };
        // Under the previous count of eight, units 4 to 7 hold the keys the count of four places
        // elsewhere until the transition retires.
        let shrinking = |transition: bool| {
            let mut schedule = repartitioned_schedule(transition);
            let mut epochs = schedule.schedule.partition_epochs.clone();
            for epoch in epochs.values_mut() {
                epoch.partitions =
                    nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(4u16));
                epoch.transition = transition.then_some(nervix_models::PartitionTransition {
                    previous: nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(8u16)),
                });
            }
            schedule = schedule.with_partition_epochs(epochs);
            schedule
        };
        let moving = with_profile_units(shrinking(true), 8);
        let retired = with_profile_units(shrinking(false), 4);
        assert_eq!(
            ScheduleDelta::classify(&moving, &retired),
            ScheduleDelta::Dynamic(vec![DynamicModelUpdate::PartitionTransitionRetired {
                node: NodeRef::new(
                    ModelKind::Relay,
                    named::<nervix_models::ModelName>("profiles")
                ),
            }])
        );
    }

    #[test]
    fn a_new_epoch_swaps_every_entity_its_parametrizer_reaches() {
        let settled = repartitioned_schedule(false);
        let mut changed = repartitioned_schedule(true);
        let next = nervix_models::ParametrizerPartitionEpoch {
            number: nervix_models::PartitionEpochNumber::FIRST.next().next(),
            partitions: nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(8u16)),
            transition: Some(nervix_models::PartitionTransition {
                previous: nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(8u16)),
            }),
        };
        changed = changed.with_partition_epochs(std::collections::BTreeMap::from([(
            named::<nervix_models::ParametrizerName>("by_tenant"),
            next,
        )]));
        assert!(ScheduleDelta::changes_a_partition_count(
            &settled.schedule,
            &changed.schedule
        ));
        let ScheduleDelta::EntitySwap { entities, .. } =
            ScheduleDelta::classify(&settled, &changed)
        else {
            panic!("a new partition epoch swaps the parametrizer's entities");
        };
        assert_eq!(
            entities,
            vec![
                NodeRef::new(
                    ModelKind::Relay,
                    named::<nervix_models::ModelName>("events")
                ),
                NodeRef::new(
                    ModelKind::Relay,
                    named::<nervix_models::ModelName>("profiles")
                ),
            ]
        );
    }

    /// A new partition epoch replaces every node that reads the rows or the materialized state of a
    /// relay its parametrizer divides, and every node that writes into one, whichever way it writes.
    /// Each writer here reads only a relay no parametrizer divides, so how it writes is all that
    /// reaches it.
    #[test]
    fn a_new_epoch_replaces_every_node_that_writes_into_a_divided_relay_however_it_writes() {
        let (_, models) = crate::registry::test_fixtures::example_graph_models(
            "repartition reach",
            "
            CREATE UNPACED DOMAIN reach;
            CREATE SCHEMA rec ( k STRING, v I64 );
            CREATE SCHEMA rec_key ( k STRING );
            CREATE PARAMETRIZER by_k SCHEMA rec_key TTL 5m PARTITIONS 2
              MAX BRANCHES 1024 EVICT LRU;
            CREATE RELAY divided SCHEMA rec PARAMETRIZED BY by_k;
            CREATE RELAY divided_state SCHEMA rec PARAMETRIZED BY by_k
              WITH MATERIALIZED STATE LAST BY TIMESTAMP;
            CREATE RELAY plain SCHEMA rec UNPARAMETRIZED;
            CREATE RELAY second_plain SCHEMA rec UNPARAMETRIZED;
            CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
            CREATE JUNCTION route FROM plain UNPARAMETRIZED TO divided INHERIT ALL FLUSH IMMEDIATE;
            CREATE JUNCTION route_arm FROM plain UNPARAMETRIZED
              TO other INHERIT ALL FLUSH IMMEDIATE
              ON ANY ERROR SEND TO divided SET k = input.k, v = input.v;
            CREATE JUNCTION own_arm FROM plain FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
              ON EVALUATION ERROR SEND TO divided SET k = input.k, v = input.v
              TO other INHERIT ALL FLUSH IMMEDIATE;
            CREATE CLIENT CONSUMER EMITTER emitter_arm FROM plain TO SCHEMA rec
              MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
              INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
              ON REJECTED ERROR SEND TO divided SET k = input.k, v = input.v;
            CREATE CORRELATOR timeout LEFT FROM plain RIGHT FROM second_plain
              CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k MATCH EARLIEST MAX TIME \
             30s
              ON CORRELATION TIMEOUT SEND TO divided, DROP UNPARAMETRIZED
              TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;
            CREATE JUNCTION reads_rows FROM divided PARAMETRIZED BY by_k
              TO other INHERIT ALL FLUSH IMMEDIATE;
            CREATE JUNCTION reads_state FROM plain UNPARAMETRIZED
              USING MATERIALIZED STATE divided_state REQUIRED SKIP
              TO other INHERIT ALL FLUSH IMMEDIATE;
            CREATE JUNCTION apart FROM plain UNPARAMETRIZED TO other INHERIT ALL FLUSH IMMEDIATE;
            ",
        );
        let schedule = crate::registry::test_fixtures::unplaced_schedule(models);

        let reached = ScheduleDelta::repartitioned_entities(
            &schedule.schedule,
            &std::collections::BTreeSet::from([named("by_k")]),
        );

        let node = |kind, name: &str| NodeRef::new(kind, named::<nervix_models::ModelName>(name));
        assert_eq!(
            reached,
            std::collections::BTreeSet::from([
                node(ModelKind::Relay, "divided"),
                node(ModelKind::Relay, "divided_state"),
                node(ModelKind::Junction, "route"),
                node(ModelKind::Junction, "route_arm"),
                node(ModelKind::Junction, "own_arm"),
                node(ModelKind::Emitter, "emitter_arm"),
                node(ModelKind::Correlator, "timeout"),
                node(ModelKind::Junction, "reads_rows"),
                node(ModelKind::Junction, "reads_state"),
            ]),
            "`apart` reads and writes no divided relay"
        );
    }
}
