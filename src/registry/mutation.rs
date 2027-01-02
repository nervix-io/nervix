//! One change to a domain's Models, and what applying it costs.
//!
//! Layer: decisions.
//!
//! - **Owns.** The create, alter and drop a statement becomes, the plan a batch of them produces,
//!   and the quiesce level each plan demands before it can be applied.
//! - **Depends on.** The Models a mutation carries and the graph it is planned against.
//! - **Must not know.** How the store persists a plan or how the runtime applies it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use ahash::{HashMap, HashSet};
use meticulous::ResultExt as _;
use nervix_models::{
    AlterClient, AlterCodec, AlterCorrelator, AlterDeduplicator, AlterEmitter, AlterGenerator,
    AlterInferencer, AlterIngestor, AlterJunction, AlterParametrizer, AlterPlacement,
    AlterReingestor, AlterRelay, AlterReorderer, AlterSchema, AlterWasmProcessor,
    AlterWindowProcessor, AlterWireSchema, AvroType, CborType, DomainSchedule, DropModel,
    DynamicModelUpdate, JsonType, Model, ModelChangeAspect, ModelIndex, ModelKind, NodeRef,
    QuiesceLevel, RequestedResourceVersion, ResourceName, StatePurge, Statement,
};
use nervix_recovery::Discarded;
use thiserror::Error;

use crate::registry::{
    domain_state::DomainState,
    graph::ActiveGraph,
    view::{ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS, RuntimeChanges},
};
/// One change to a domain's Models.
///
/// `Version` follows [`Model`]: a mutation read from a statement carries the resource versions the
/// statement wrote, and planning pins them to numbers before a mutation is folded into stored
/// configuration.
#[derive(Debug, Clone)]
pub(crate) enum RegistryMutation<Version = u64> {
    Create(Box<Model<Version>>),
    Labels {
        entity: NodeRef,
        mutation: nervix_models::EntityLabelMutation,
    },
    AlterSchema(AlterSchema),
    AlterWireJsonSchema(AlterWireSchema<JsonType>),
    AlterWireCborSchema(AlterWireSchema<CborType>),
    AlterWireAvroSchema(AlterWireSchema<AvroType>),
    AlterCodec(AlterCodec),
    AlterRelay(AlterRelay),
    AlterJunction(AlterJunction),
    AlterDeduplicator(AlterDeduplicator),
    AlterReorderer(AlterReorderer),
    AlterWindowProcessor(AlterWindowProcessor),
    AlterCorrelator(AlterCorrelator),
    AlterInferencer(AlterInferencer),
    AlterWasmProcessor(AlterWasmProcessor),
    AlterEmitter(AlterEmitter),
    AlterIngestor(AlterIngestor),
    AlterReingestor(AlterReingestor),
    AlterGenerator(AlterGenerator),
    AlterClient(AlterClient),
    AlterPlacement(AlterPlacement),
    AlterParametrizer(AlterParametrizer),
    Drop(DropModel),
}

#[derive(Debug, Error)]
#[error("the statement is not a model mutation")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "statement conversion returns the ordinary not-a-mutation outcome"
    )
)]
pub(crate) struct RegistryMutationConversionError;

impl TryFrom<&Statement> for RegistryMutation<RequestedResourceVersion> {
    type Error = RegistryMutationConversionError;

    fn try_from(statement: &Statement) -> Result<Self, Self::Error> {
        let mutation = match statement {
            Statement::MutateEntityLabels(nervix_models::MutateEntityLabels {
                entity: nervix_models::EntityLabelTarget::Model(entity),
                mutation,
            }) => Self::Labels {
                entity: entity.clone(),
                mutation: mutation.clone(),
            },
            Statement::Create(create) => Self::Create(create.body.clone()),
            Statement::AlterSchema(alter) => Self::AlterSchema(alter.clone()),
            Statement::AlterWireJsonSchema(alter) => Self::AlterWireJsonSchema(alter.clone()),
            Statement::AlterWireCborSchema(alter) => Self::AlterWireCborSchema(alter.clone()),
            Statement::AlterWireAvroSchema(alter) => Self::AlterWireAvroSchema(alter.clone()),
            Statement::AlterCodec(alter) => Self::AlterCodec(alter.clone()),
            Statement::AlterRelay(alter) => Self::AlterRelay(alter.clone()),
            Statement::AlterJunction(alter) => Self::AlterJunction(alter.clone()),
            Statement::AlterDeduplicator(alter) => Self::AlterDeduplicator(alter.clone()),
            Statement::AlterReorderer(alter) => Self::AlterReorderer(alter.clone()),
            Statement::AlterWindowProcessor(alter) => Self::AlterWindowProcessor(alter.clone()),
            Statement::AlterCorrelator(alter) => Self::AlterCorrelator(alter.clone()),
            Statement::AlterInferencer(alter) => Self::AlterInferencer(alter.clone()),
            Statement::AlterWasmProcessor(alter) => Self::AlterWasmProcessor(alter.clone()),
            Statement::AlterEmitter(alter) => Self::AlterEmitter(alter.clone()),
            Statement::AlterIngestor(alter) => Self::AlterIngestor(alter.clone()),
            Statement::AlterReingestor(alter) => Self::AlterReingestor(alter.clone()),
            Statement::AlterGenerator(alter) => Self::AlterGenerator(alter.clone()),
            Statement::AlterClient(alter) => Self::AlterClient(alter.clone()),
            Statement::AlterPlacement(alter) => Self::AlterPlacement(alter.clone()),
            Statement::AlterParametrizer(alter) => Self::AlterParametrizer(alter.clone()),
            Statement::Drop(drop) => Self::Drop(drop.clone()),
            _ => return Err(RegistryMutationConversionError),
        };
        Ok(mutation)
    }
}

impl RegistryMutation<RequestedResourceVersion> {
    /// Project accepted statements with the creation semantics their operands retain.
    pub(crate) fn fold_statement(
        statement: &Statement,
        models: &mut ModelIndex<RequestedResourceVersion>,
    ) {
        if !statement.is_model_mutation() || matches!(statement, Statement::RebindResource(_)) {
            return;
        }
        if let Statement::Create(create) = statement
            && create.if_not_exists
            && models.contains(&create.body.node_ref())
        {
            return;
        }
        Self::try_from(statement)
            .assured("every non-rebind model mutation has a registry mutation")
            .fold_into_models(models);
    }

    /// Pins every resource version this mutation writes through `pin`, which returns the concrete
    /// version a written one resolves to. Only a create binds resources; every other mutation is
    /// carried over unchanged.
    pub(crate) fn pin_resource_versions<Error>(
        self,
        pin: impl FnMut(&ResourceName, RequestedResourceVersion) -> Result<u64, Error>,
    ) -> Result<RegistryMutation, Error> {
        let pinned = match self {
            Self::Create(model) => {
                RegistryMutation::Create(Box::new(model.try_map_resource_versions(pin)?))
            }
            Self::Labels { entity, mutation } => RegistryMutation::Labels { entity, mutation },
            Self::AlterSchema(alter) => RegistryMutation::AlterSchema(alter),
            Self::AlterWireJsonSchema(alter) => RegistryMutation::AlterWireJsonSchema(alter),
            Self::AlterWireCborSchema(alter) => RegistryMutation::AlterWireCborSchema(alter),
            Self::AlterWireAvroSchema(alter) => RegistryMutation::AlterWireAvroSchema(alter),
            Self::AlterCodec(alter) => RegistryMutation::AlterCodec(alter),
            Self::AlterRelay(alter) => RegistryMutation::AlterRelay(alter),
            Self::AlterJunction(alter) => RegistryMutation::AlterJunction(alter),
            Self::AlterDeduplicator(alter) => RegistryMutation::AlterDeduplicator(alter),
            Self::AlterReorderer(alter) => RegistryMutation::AlterReorderer(alter),
            Self::AlterWindowProcessor(alter) => RegistryMutation::AlterWindowProcessor(alter),
            Self::AlterCorrelator(alter) => RegistryMutation::AlterCorrelator(alter),
            Self::AlterInferencer(alter) => RegistryMutation::AlterInferencer(alter),
            Self::AlterWasmProcessor(alter) => RegistryMutation::AlterWasmProcessor(alter),
            Self::AlterEmitter(alter) => RegistryMutation::AlterEmitter(alter),
            Self::AlterIngestor(alter) => RegistryMutation::AlterIngestor(alter),
            Self::AlterReingestor(alter) => RegistryMutation::AlterReingestor(alter),
            Self::AlterGenerator(alter) => RegistryMutation::AlterGenerator(alter),
            Self::AlterClient(alter) => RegistryMutation::AlterClient(alter),
            Self::AlterPlacement(alter) => RegistryMutation::AlterPlacement(alter),
            Self::AlterParametrizer(alter) => RegistryMutation::AlterParametrizer(alter),
            Self::Drop(drop) => RegistryMutation::Drop(drop),
        };
        Ok(pinned)
    }
}

impl<Version: Clone> RegistryMutation<Version> {
    pub(in crate::registry) fn target_key(&self) -> NodeRef {
        match self {
            Self::Create(model) => model.node_ref(),
            Self::Labels { entity, .. } => entity.clone(),
            Self::AlterSchema(alter) => NodeRef::new(ModelKind::Schema, alter.schema.clone()),
            Self::AlterWireJsonSchema(alter) => {
                NodeRef::new(ModelKind::WireJsonSchema, alter.schema.clone())
            }
            Self::AlterWireCborSchema(alter) => {
                NodeRef::new(ModelKind::WireCborSchema, alter.schema.clone())
            }
            Self::AlterWireAvroSchema(alter) => {
                NodeRef::new(ModelKind::WireAvroSchema, alter.schema.clone())
            }
            Self::AlterCodec(alter) => NodeRef::new(ModelKind::Codec, alter.codec.clone()),
            Self::AlterRelay(alter) => NodeRef::new(ModelKind::Relay, alter.relay.clone()),
            Self::AlterJunction(alter) => NodeRef::new(ModelKind::Junction, alter.junction.clone()),
            Self::AlterDeduplicator(alter) => {
                NodeRef::new(ModelKind::Deduplicator, alter.deduplicator.clone())
            }
            Self::AlterReorderer(alter) => {
                NodeRef::new(ModelKind::Reorderer, alter.reorderer.clone())
            }
            Self::AlterWindowProcessor(alter) => {
                NodeRef::new(ModelKind::WindowProcessor, alter.window_processor.clone())
            }
            Self::AlterCorrelator(alter) => {
                NodeRef::new(ModelKind::Correlator, alter.correlator.clone())
            }
            Self::AlterInferencer(alter) => {
                NodeRef::new(ModelKind::Inferencer, alter.inferencer.clone())
            }
            Self::AlterWasmProcessor(alter) => {
                NodeRef::new(ModelKind::WasmProcessor, alter.wasm_processor.clone())
            }
            Self::AlterEmitter(alter) => NodeRef::new(ModelKind::Emitter, alter.emitter.clone()),
            Self::AlterIngestor(alter) => NodeRef::new(ModelKind::Ingestor, alter.ingestor.clone()),
            Self::AlterReingestor(alter) => {
                NodeRef::new(ModelKind::Reingestor, alter.reingestor.clone())
            }
            Self::AlterGenerator(alter) => {
                NodeRef::new(ModelKind::Generator, alter.generator.clone())
            }
            Self::AlterClient(alter) => NodeRef::new(ModelKind::Client, &alter.client),
            Self::AlterPlacement(alter) => {
                NodeRef::new(ModelKind::Placement, alter.placement.clone())
            }
            Self::AlterParametrizer(alter) => {
                NodeRef::new(ModelKind::Parametrizer, alter.parametrizer.clone())
            }
            Self::Drop(drop) => NodeRef::new(drop.kind, drop.name.clone()),
        }
    }

    /// Fold this mutation into `models` without validating the outcome. An alteration that no
    /// longer applies leaves the stored model as it was, so a description of queued configuration
    /// never fails on an intermediate state its later statements repair.
    pub(in crate::registry) fn fold_into_models(&self, models: &mut ModelIndex<Version>) {
        match self {
            Self::Create(model) => {
                models.insert(model.as_ref().clone());
            }
            Self::Drop(_) => {
                models.remove(&self.target_key());
            }
            _ => {
                let Some(mut model) = models.remove(&self.target_key()) else {
                    return;
                };
                self.apply_alteration(&mut model);
                models.insert(model);
            }
        }
    }

    /// Fold one alteration into the model it targets, keeping the model as it was when the
    /// alteration no longer applies.
    ///
    /// Every arm below discards its outcome for the reason [`Self::fold_into_models`] gives: this
    /// walk describes queued configuration rather than committing it, and a statement that reads
    /// as invalid against an intermediate state is routinely repaired by a later statement in the
    /// same batch. Validation happens once, on the batch's final models, where a rejection can
    /// name the statement that caused it.
    fn apply_alteration(&self, model: &mut Model<Version>) {
        match (self, model) {
            (Self::Labels { mutation, .. }, model) => model.labels_mut().apply(mutation),
            (Self::AlterClient(alter), model) => {
                model
                    .apply_client_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterSchema(alter), Model::Schema(schema)) => {
                schema
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterWireJsonSchema(alter), Model::WireJsonSchema(schema)) => {
                schema
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterWireCborSchema(alter), Model::WireCborSchema(schema)) => {
                schema
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterWireAvroSchema(alter), Model::WireAvroSchema(schema)) => {
                schema
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterCodec(alter), Model::Codec(codec)) => {
                codec
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterRelay(alter), Model::Relay(relay)) => {
                relay
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterJunction(alter), Model::Junction(junction)) => {
                junction
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterDeduplicator(alter), Model::Deduplicator(deduplicator)) => {
                deduplicator
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterReorderer(alter), Model::Reorderer(reorderer)) => {
                reorderer
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterWindowProcessor(alter), Model::WindowProcessor(window_processor)) => {
                window_processor
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterCorrelator(alter), Model::Correlator(correlator)) => {
                correlator
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterInferencer(alter), Model::Inferencer(inferencer)) => {
                inferencer
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterWasmProcessor(alter), Model::WasmProcessor(wasm_processor)) => {
                wasm_processor
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterEmitter(alter), Model::Emitter(emitter)) => {
                emitter
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterIngestor(alter), Model::Ingestor(ingestor)) => {
                ingestor
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterReingestor(alter), Model::Reingestor(reingestor)) => {
                reingestor
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterGenerator(alter), Model::Generator(generator)) => {
                generator
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterPlacement(alter), Model::Placement(placement)) => {
                placement
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            (Self::AlterParametrizer(alter), Model::Parametrizer(parametrizer)) => {
                parametrizer
                    .apply_alter(alter)
                    .discarded(ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS);
            }
            _ => {}
        }
    }
}

#[derive(Debug, Clone)]
pub(in crate::registry) enum RegistryPersistMutation {
    Create(Model),
    Replace(Model),
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedMutations {
    pub(in crate::registry) base_models: ModelIndex,
    pub(in crate::registry) base_graph: ActiveGraph,
    pub(in crate::registry) domain_state: DomainState,
    pub(in crate::registry) models_to_persist: HashMap<NodeRef, RegistryPersistMutation>,
    pub(in crate::registry) drops_in_batch: HashSet<NodeRef>,
    pub(in crate::registry) runtime_changes: RuntimeChanges,
    pub(in crate::registry) quiesce: QuiescePlan,
}

#[derive(Debug, Clone)]
pub(crate) struct TransactionMutationPreflight {
    pub(in crate::registry) planned: Option<PlannedMutations>,
    pub(in crate::registry) candidate_models: ModelIndex,
    pub(in crate::registry) incomplete_reason: Option<String>,
}

impl TransactionMutationPreflight {
    pub(crate) fn candidate_models(&self) -> &ModelIndex {
        &self.candidate_models
    }

    pub(crate) fn incomplete_reason(&self) -> Option<&str> {
        self.incomplete_reason.as_deref()
    }
}

impl PlannedMutations {
    pub(crate) fn quiesce(&self) -> &QuiescePlan {
        &self.quiesce
    }

    pub(crate) fn is_noop(&self) -> bool {
        self.models_to_persist.is_empty() && self.drops_in_batch.is_empty()
    }

    /// The nodes the batch removes from the domain. A node a later statement of the batch creates
    /// again is not one of them.
    pub(crate) fn drops(&self) -> &HashSet<NodeRef> {
        &self.drops_in_batch
    }

    /// Whether the batch creates, changes, or drops a VHOST, whose hostnames and TLS binding every
    /// node's HTTPS listener presents. The changed set is the batch's own diff, so this walks it
    /// once rather than looking a key up.
    pub(crate) fn changes_vhosts(&self) -> bool {
        self.quiesce.changed().iter().any(|change| {
            change.node.kind == ModelKind::Vhost && self.configuration_changes(&change.node)
        })
    }

    pub(crate) fn candidate_graph(&self) -> Option<&ActiveGraph> {
        self.runtime_changes.graph.as_ref()
    }

    pub(crate) fn base_graph(&self) -> &ActiveGraph {
        &self.base_graph
    }

    /// The graph that publishing the domain's Models from before the batch gives it again: its base
    /// graph, or none for a domain the batch started from no Model.
    pub(crate) fn restored_graph(&self) -> Option<ActiveGraph> {
        if self.base_models.is_empty() {
            return None;
        }
        Some(self.base_graph.clone())
    }

    pub(crate) fn resulting_graph(&self) -> &ActiveGraph {
        &self.domain_state.graph
    }

    /// The processors whose state ends with the change although something is still to come out of
    /// it, each named once. What is left in them leaves before the change applies, because no unit
    /// goes on from it.
    ///
    /// A reorderer is one of them when the change replaces its ordering key, by `ALTER REORDERER …
    /// SET BY` or by an edit of its key schema's fields: the rows it holds were admitted under the
    /// key that ends, so they leave in that key's order. A window and a WASM processor, which start
    /// results as time passes, are when the change drops them or gives their state another meaning.
    pub(crate) fn ending_processors(&self) -> Vec<NodeRef> {
        let mut ending = BTreeSet::new();
        for change in self.quiesce.changed() {
            let ends = match change.node.kind {
                ModelKind::Reorderer => change.state_resets.contains(&StatePurge::ReordererBuffer),
                kind => kind.starts_results_in_time() && !change.state_resets.is_empty(),
            };
            if ends {
                ending.insert(change.node.clone());
            }
        }
        for (processor, base) in &self.base_graph.indices {
            if !processor.kind.starts_results_in_time() {
                continue;
            }
            let goes_on = match self.domain_state.graph.indices.get(processor) {
                Some(candidate) => {
                    self.base_graph.schema_fingerprint_for_index(*base)
                        == self
                            .domain_state
                            .graph
                            .schema_fingerprint_for_index(*candidate)
                }
                None => false,
            };
            if !goes_on {
                ending.insert(processor.clone());
            }
        }
        ending.into_iter().collect()
    }

    /// Every model the batch would create or replace, ordered by kind and identifier so boundary
    /// validation reports the same model first for the same batch.
    pub(crate) fn changed_models(&self) -> Vec<&Model> {
        let mut changed = self.models_to_persist.iter().collect::<Vec<_>>();
        changed.sort_by(|(left, _), (right, _)| {
            left.kind
                .as_str()
                .cmp(right.kind.as_str())
                .then_with(|| left.identifier.as_str().cmp(right.identifier.as_str()))
        });
        changed
            .into_iter()
            .map(|(_, mutation)| match mutation {
                RegistryPersistMutation::Create(model)
                | RegistryPersistMutation::Replace(model) => model,
            })
            .collect()
    }

    fn configuration_changes(&self, node: &NodeRef) -> bool {
        match (
            self.base_models.get(node),
            self.domain_state.models.get(node),
        ) {
            (Some(base), Some(candidate)) => {
                base.execution_configuration() != candidate.execution_configuration()
            }
            _ => true,
        }
    }

    /// External validation and UDF preparation follow configuration, never metadata alone.
    pub(crate) fn execution_changed_models(&self) -> Vec<&Model> {
        let mut changed = self.changed_models();
        changed.retain(|model| self.configuration_changes(&model.node_ref()));
        changed
    }

    /// Whether the batch changes nothing but metadata: it drops no Model, and every Model it
    /// writes already exists with the execution configuration it keeps.
    pub(crate) fn changes_only_metadata(&self) -> bool {
        if !self.drops_in_batch.is_empty() {
            return false;
        }
        for node in self.models_to_persist.keys() {
            if self.configuration_changes(node) {
                return false;
            }
        }
        true
    }

    /// The Models of `current` carrying the definitions this batch writes, which leave every unit
    /// where it is, or `None` when `current` does not schedule a Model the batch writes.
    pub(crate) fn definitions_in_place(&self, current: &DomainSchedule) -> Option<DomainSchedule> {
        let mut schedule = current.clone();
        for node in self.models_to_persist.keys() {
            let candidate = self.domain_state.models.get(node)?;
            let scheduled = schedule.nodes.get_mut(node)?;
            *scheduled.config = candidate.clone();
        }
        Some(schedule)
    }

    /// Every model of one kind the batch would leave active, including the models it does not
    /// change. Callers that must compile or bind a whole family at once need the candidate set,
    /// not just the mutated members.
    pub(crate) fn candidate_models_of_kind(&self, kind: ModelKind) -> Vec<&Model> {
        let mut candidates = self
            .domain_state
            .models
            .iter()
            .filter(|(key, _)| key.kind == kind)
            .collect::<Vec<_>>();
        candidates.sort_by(|(left, _), (right, _)| {
            left.identifier.as_str().cmp(right.identifier.as_str())
        });
        candidates.into_iter().map(|(_, model)| model).collect()
    }

    pub(crate) fn candidate_model(&self, node: &NodeRef) -> Option<&Model> {
        self.domain_state.models.get(node)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChangedModelImpact {
    pub(crate) node: NodeRef,
    pub(crate) level: QuiesceLevel,
    pub(crate) state_resets: Vec<StatePurge>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QuiescePlan {
    level: QuiesceLevel,
    affected_entities: Vec<NodeRef>,
    changed: Vec<ChangedModelImpact>,
}

impl QuiescePlan {
    pub(crate) fn level(&self) -> QuiesceLevel {
        self.level
    }

    pub(crate) fn affected_entities(&self) -> &[NodeRef] {
        &self.affected_entities
    }

    pub(crate) fn changed(&self) -> &[ChangedModelImpact] {
        &self.changed
    }
}

pub(in crate::registry) fn classify_quiesce(
    base: &ModelIndex,
    candidate: &ModelIndex,
    base_graph: &ActiveGraph,
    candidate_graph: &ActiveGraph,
) -> QuiescePlan {
    let mut level = QuiesceLevel::Dynamic;
    let mut affected_entities = Vec::new();
    let mut changed = Vec::new();

    for (key, base_model) in base {
        let (change_level, state_resets) = match candidate.get(key) {
            Some(candidate_model) => {
                let aspects = base_model.change_aspects_against(candidate_model);
                let mut purges = aspects.state_purges();
                if let Some(purge) =
                    key_schema_change_purge(base, candidate, base_model, candidate_model)
                    && !purges.contains(&purge)
                {
                    purges.push(purge);
                }
                if aspects.is_empty() && purges.is_empty() {
                    continue;
                }
                // Every purge an aspect declares comes at entity pause or above, and so does the
                // purge an edit of the key schema's fields adds to a processor that did not change.
                let mut level = if purges.is_empty() {
                    aspects.quiesce_level()
                } else {
                    aspects.quiesce_level().max(QuiesceLevel::EntityPause)
                };
                for update in aspects.dynamic_updates() {
                    if let DynamicModelUpdate::ClientMountVersion { client } = update
                        && !crate::registry::schedule_delta::models_support_live_client_mount_reload(
                            base.into_iter()
                                .map(|(_, model)| model)
                                .chain(candidate.into_iter().map(|(_, model)| model)),
                            client,
                        )
                    {
                        level = level.max(QuiesceLevel::DomainPause);
                    }
                }
                (level, purges)
            }
            None => (ModelChangeAspect::EntityDropped.quiesce_level(), Vec::new()),
        };
        level = level.max(change_level);
        changed.push(ChangedModelImpact {
            node: key.clone(),
            level: change_level,
            state_resets,
        });
    }

    for key in candidate.nodes().filter(|key| !base.contains(key)) {
        let change_level = ModelChangeAspect::EntityCreated.quiesce_level();
        level = level.max(change_level);
        changed.push(ChangedModelImpact {
            node: key.clone(),
            level: change_level,
            state_resets: Vec::new(),
        });
    }

    if level.requires_domain_pause() {
        for graph in [base_graph, candidate_graph] {
            affected_entities.extend(
                graph
                    .whole_impact()
                    .nodes
                    .into_iter()
                    .filter(|coverage| coverage.branches.is_some())
                    .map(|coverage| coverage.node),
            );
        }
    } else {
        for change in &changed {
            if !change.level.requires_entity_pause() {
                continue;
            }
            for graph in [base_graph, candidate_graph] {
                affected_entities.extend(
                    graph
                        .downstream_impact(&change.node)
                        .nodes
                        .into_iter()
                        .filter(|coverage| coverage.branches.is_some())
                        .map(|coverage| coverage.node),
                );
            }
        }
    }

    affected_entities.sort_by(|left, right| {
        left.kind
            .as_str()
            .cmp(right.kind.as_str())
            .then_with(|| left.identifier.as_str().cmp(right.identifier.as_str()))
    });
    affected_entities.dedup();
    QuiescePlan {
        level,
        affected_entities,
        changed,
    }
}

/// The state a processor keeps under its named key that an edit of the key schema's fields
/// invalidates, when `before` and `after` are one deduplicator, one reorderer or one correlator
/// whose key schema's fields differ between `base` and `candidate`.
fn key_schema_change_purge(
    base: &ModelIndex,
    candidate: &ModelIndex,
    before: &Model,
    after: &Model,
) -> Option<StatePurge> {
    let (before_schema, after_schema, purge) = match (before, after) {
        (Model::Deduplicator(before), Model::Deduplicator(after)) => (
            &before.deduplicate_on.schema,
            &after.deduplicate_on.schema,
            StatePurge::DeduplicatorKeyspace,
        ),
        (Model::Reorderer(before), Model::Reorderer(after)) => (
            &before.order_by.schema,
            &after.order_by.schema,
            StatePurge::ReordererBuffer,
        ),
        // A changed key schema changes what every waiting record's key means.
        (Model::Correlator(before), Model::Correlator(after)) => (
            &before.correlate_by.schema,
            &after.correlate_by.schema,
            StatePurge::CorrelationBuffer,
        ),
        _ => return None,
    };
    let before_fields = base
        .configured::<nervix_models::CreateSchema>(before_schema)
        .map(|schema| &schema.fields);
    let after_fields = candidate
        .configured::<nervix_models::CreateSchema>(after_schema)
        .map(|schema| &schema.fields);
    (before_fields != after_fields).then_some(purge)
}
