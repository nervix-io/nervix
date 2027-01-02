//! Applying one model run to a domain's Models.
//!
//! Layer: decisions.
//!
//! - **Owns.** The Models a run of mutations reaches statement by statement, the checks that concern
//!   only the Models a statement addresses, and the rule that a run drops nothing its result still
//!   uses.
//! - **Depends on.** The vocabulary, the mutations of a run and the references a Model's
//!   configuration names.
//! - **Must not know.** The graph. A run that is still being applied is a [`PartialModelRun`] and
//!   never the [`ModelIndex`] a graph is built from, so no in-between state can be built or checked
//!   as one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{
    CreateAvroWireSchema, CreateCodec, CreateCorrelator, CreateDeduplicator, CreateEmitter,
    CreateGenerator, CreateInferencer, CreateIngestor, CreateJunction, CreateParametrizer,
    CreatePlacement, CreateReingestor, CreateRelay, CreateReorderer, CreateSchema,
    CreateWasmProcessor, CreateWindowProcessor, DomainName, Model, ModelIndex, ModelKind,
    ModelName, NodeRef, ResourceName, TransactionModelTransition,
};
use tracing::{info, warn};

use crate::registry::{
    error::RegistryError, mutation::RegistryMutation, placement::is_placement_runtime_model,
    references::ConfigurationReferences,
};

/// The Models a run has reached while some of its statements are still to come.
///
/// Nothing turns it into the [`ModelIndex`] a graph is built from. Only [`AppliedModelRun`] holds
/// the Models of a run that way, and it is produced from every statement of the run at once.
#[derive(Debug, Clone)]
pub(in crate::registry) struct PartialModelRun {
    models: ModelIndex,
}

impl PartialModelRun {
    pub(in crate::registry) fn starting_from(base: ModelIndex) -> Self {
        Self { models: base }
    }

    pub(in crate::registry) fn contains(&self, node: &NodeRef) -> bool {
        self.models.contains(node)
    }

    pub(in crate::registry) fn get(&self, node: &NodeRef) -> Option<&Model> {
        self.models.get(node)
    }

    pub(in crate::registry) fn nodes(&self) -> impl Iterator<Item = &NodeRef> {
        self.models.nodes()
    }

    /// The nodes whose Model binds a version of `resource`.
    pub(in crate::registry) fn nodes_binding(&self, resource: &ResourceName) -> BTreeSet<NodeRef> {
        let mut binding = BTreeSet::new();
        for (node, model) in &self.models {
            if model.resource_version(resource).is_some() {
                binding.insert(node.clone());
            }
        }
        binding
    }

    /// Puts `model` in the place of the Model its node already has.
    pub(in crate::registry) fn replace(&mut self, model: Model) {
        self.models.insert(model);
    }

    /// Applies one mutation without judging it, as [`RegistryMutation::fold_into_models`] describes
    /// queued configuration.
    pub(in crate::registry) fn fold(&mut self, mutation: &RegistryMutation) {
        mutation.fold_into_models(&mut self.models);
    }

    /// Applies one mutation, refusing one the Models it addresses cannot take, and returns the
    /// Model a `DROP` removed.
    fn apply(
        &mut self,
        domain: &DomainName,
        mutation: &RegistryMutation,
    ) -> Result<Option<Model>, Report<RegistryError>> {
        let candidate = &mut self.models;
        match mutation {
            RegistryMutation::Create(model) => {
                let identifier = model.name();
                let key = model.node_ref();

                info!(
                    domain = domain.as_str(),
                    model = identifier.as_str(),
                    kind = model.kind().as_str(),
                    "staging model create from batch"
                );

                if candidate.contains(&key) {
                    warn!(
                        domain = domain.as_str(),
                        model = identifier.as_str(),
                        kind = model.kind().as_str(),
                        "rejecting batch because model already exists"
                    );
                    return Err(Report::new(RegistryError::AlreadyExists {
                        domain: domain.as_str().to_string(),
                        identifier: identifier.as_str().to_string(),
                    }));
                }

                candidate.insert(model.as_ref().clone());
            }
            RegistryMutation::Labels { entity, mutation } => {
                let Some(mut model) = candidate.remove(entity) else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_owned(),
                        identifier: entity.identifier.as_str().to_owned(),
                    }));
                };
                model.labels_mut().apply(mutation);
                candidate.insert(model);
            }
            RegistryMutation::AlterClient(alter) => {
                let key = mutation.target_key();
                let Some(mut client) = candidate.remove(&key) else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_owned(),
                        identifier: alter.client.as_str().to_owned(),
                    }));
                };
                client.apply_client_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.client.as_str(), rejection)
                })?;
                candidate.insert(client);
            }
            RegistryMutation::AlterSchema(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.schema.as_str(),
                    kind = ModelKind::Schema.as_str(),
                    "staging schema alter from batch"
                );

                let Some(schema) = candidate.configured_mut::<CreateSchema>(alter.schema.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.schema.as_str().to_string(),
                    }));
                };
                schema.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.schema.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterWireJsonSchema(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.schema.as_str(),
                    kind = ModelKind::WireJsonSchema.as_str(),
                    "staging JSON wire schema alter from batch"
                );

                let Some(schema) = candidate.narrowed_mut(
                    ModelKind::WireJsonSchema,
                    alter.schema.clone(),
                    |model| {
                        if let Model::WireJsonSchema(schema) = model {
                            Some(schema)
                        } else {
                            None
                        }
                    },
                ) else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.schema.as_str().to_string(),
                    }));
                };
                schema.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.schema.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterWireCborSchema(alter) => {
                let Some(schema) = candidate.narrowed_mut(
                    ModelKind::WireCborSchema,
                    alter.schema.clone(),
                    |model| {
                        if let Model::WireCborSchema(schema) = model {
                            Some(schema)
                        } else {
                            None
                        }
                    },
                ) else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.schema.as_str().to_string(),
                    }));
                };
                schema.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.schema.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterWireAvroSchema(alter) => {
                let Some(schema) =
                    candidate.configured_mut::<CreateAvroWireSchema>(alter.schema.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.schema.as_str().to_string(),
                    }));
                };
                schema.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.schema.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterCodec(alter) => {
                let Some(codec) = candidate.configured_mut::<CreateCodec>(alter.codec.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.codec.as_str().to_string(),
                    }));
                };
                codec.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.codec.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterRelay(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.relay.as_str(),
                    kind = ModelKind::Relay.as_str(),
                    "staging relay alter from batch"
                );

                let Some(relay) = candidate.configured_mut::<CreateRelay>(alter.relay.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.relay.as_str().to_string(),
                    }));
                };
                relay.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.relay.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterParametrizer(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.parametrizer.as_str(),
                    kind = ModelKind::Parametrizer.as_str(),
                    "staging parametrizer alter from batch"
                );

                let Some(parametrizer) =
                    candidate.configured_mut::<CreateParametrizer>(alter.parametrizer.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.parametrizer.as_str().to_string(),
                    }));
                };
                parametrizer.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.parametrizer.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterJunction(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.junction.as_str(),
                    kind = ModelKind::Junction.as_str(),
                    "staging junction alter from batch"
                );

                let Some(junction) =
                    candidate.configured_mut::<CreateJunction>(alter.junction.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.junction.as_str().to_string(),
                    }));
                };
                junction.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.junction.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterDeduplicator(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.deduplicator.as_str(),
                    kind = ModelKind::Deduplicator.as_str(),
                    "staging deduplicator alter from batch"
                );

                let Some(deduplicator) =
                    candidate.configured_mut::<CreateDeduplicator>(alter.deduplicator.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.deduplicator.as_str().to_string(),
                    }));
                };
                deduplicator.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.deduplicator.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterReorderer(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.reorderer.as_str(),
                    kind = ModelKind::Reorderer.as_str(),
                    "staging reorderer alter from batch"
                );

                let Some(reorderer) =
                    candidate.configured_mut::<CreateReorderer>(alter.reorderer.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.reorderer.as_str().to_string(),
                    }));
                };
                reorderer.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.reorderer.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterWindowProcessor(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.window_processor.as_str(),
                    kind = ModelKind::WindowProcessor.as_str(),
                    "staging window processor alter from batch"
                );

                let Some(window_processor) = candidate
                    .configured_mut::<CreateWindowProcessor>(alter.window_processor.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.window_processor.as_str().to_string(),
                    }));
                };
                window_processor.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.window_processor.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterCorrelator(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.correlator.as_str(),
                    kind = ModelKind::Correlator.as_str(),
                    "staging correlator alter from batch"
                );

                let Some(correlator) =
                    candidate.configured_mut::<CreateCorrelator>(alter.correlator.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.correlator.as_str().to_string(),
                    }));
                };
                correlator.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.correlator.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterInferencer(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.inferencer.as_str(),
                    kind = ModelKind::Inferencer.as_str(),
                    "staging inferencer alter from batch"
                );

                let Some(inferencer) =
                    candidate.configured_mut::<CreateInferencer>(alter.inferencer.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.inferencer.as_str().to_string(),
                    }));
                };
                inferencer.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.inferencer.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterWasmProcessor(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.wasm_processor.as_str(),
                    kind = ModelKind::WasmProcessor.as_str(),
                    "staging WASM processor alter from batch"
                );

                let Some(wasm_processor) =
                    candidate.configured_mut::<CreateWasmProcessor>(alter.wasm_processor.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.wasm_processor.as_str().to_string(),
                    }));
                };
                wasm_processor.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.wasm_processor.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterEmitter(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.emitter.as_str(),
                    kind = ModelKind::Emitter.as_str(),
                    "staging emitter alter from batch"
                );

                let Some(emitter) =
                    candidate.configured_mut::<CreateEmitter>(alter.emitter.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.emitter.as_str().to_string(),
                    }));
                };
                emitter.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.emitter.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterIngestor(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.ingestor.as_str(),
                    kind = ModelKind::Ingestor.as_str(),
                    "staging ingestor alter from batch"
                );

                let Some(ingestor) =
                    candidate.configured_mut::<CreateIngestor>(alter.ingestor.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.ingestor.as_str().to_string(),
                    }));
                };
                ingestor.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.ingestor.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterReingestor(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.reingestor.as_str(),
                    kind = ModelKind::Reingestor.as_str(),
                    "staging reingestor alter from batch"
                );

                let Some(reingestor) =
                    candidate.configured_mut::<CreateReingestor>(alter.reingestor.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.reingestor.as_str().to_string(),
                    }));
                };
                reingestor.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.reingestor.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterGenerator(alter) => {
                info!(
                    domain = domain.as_str(),
                    model = alter.generator.as_str(),
                    kind = ModelKind::Generator.as_str(),
                    "staging generator alter from batch"
                );

                let Some(generator) =
                    candidate.configured_mut::<CreateGenerator>(alter.generator.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.generator.as_str().to_string(),
                    }));
                };
                generator.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.generator.as_str(), rejection)
                })?;
            }
            RegistryMutation::AlterPlacement(alter) => {
                let key = NodeRef::new(ModelKind::Placement, alter.placement.clone());
                info!(
                    domain = domain.as_str(),
                    model = alter.placement.as_str(),
                    kind = ModelKind::Placement.as_str(),
                    "staging placement alter from batch"
                );
                // A placement alteration may rename it, and the index keys a model by its own
                // name, so the entry leaves the index and re-enters under the resulting name.
                let Some(placement) =
                    candidate.configured_mut::<CreatePlacement>(key.identifier.clone())
                else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: alter.placement.as_str().to_string(),
                    }));
                };
                let mut altered = placement.clone();
                altered.apply_alter(alter).map_err(|rejection| {
                    RegistryError::invalid_model(domain, alter.placement.as_str(), rejection)
                })?;
                let model = Model::Placement(altered);
                let next_key = model.node_ref();
                if next_key != key && candidate.contains(&next_key) {
                    return Err(Report::new(RegistryError::AlreadyExists {
                        domain: domain.as_str().to_string(),
                        identifier: model.name().as_str().to_string(),
                    }));
                }
                candidate.remove(&key).verified(
                    "the placement being altered was resolved from this same index by this key \
                     above",
                );
                candidate.insert(model);
            }
            RegistryMutation::Drop(drop) => {
                let key = NodeRef::new(drop.kind, drop.name.clone());
                info!(
                    domain = domain.as_str(),
                    model = drop.name.as_str(),
                    kind = drop.kind.as_str(),
                    "staging model drop from batch"
                );

                let Some(dropped) = candidate.remove(&key) else {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: drop.name.as_str().to_string(),
                    }));
                };
                return Ok(Some(dropped));
            }
        }
        Ok(None)
    }
}

/// The Models one complete model run leaves, beside the Models it started from.
///
/// This is the only form in which the Models of a run reach the graph. Both constructors take the
/// whole run, so a graph is built from what a run leaves and never from part of it.
#[derive(Debug, Clone)]
pub(in crate::registry) struct AppliedModelRun {
    base: ModelIndex,
    result: ModelIndex,
    /// Each entity a statement of the run dropped and the result does not hold, as it was when it
    /// was dropped.
    dropped: BTreeMap<NodeRef, Model>,
}

impl AppliedModelRun {
    /// Applies `mutations` to `base` in written order. Only the checks that concern the Models a
    /// statement addresses run here: a name already taken, a missing target, or an alteration its
    /// Model cannot take.
    pub(in crate::registry) fn apply(
        domain: &DomainName,
        base: ModelIndex,
        mutations: &[RegistryMutation],
    ) -> Result<Self, Report<RegistryError>> {
        let mut run = PartialModelRun::starting_from(base.clone());
        let mut dropped = BTreeMap::new();
        for mutation in mutations {
            if let Some(model) = run.apply(domain, mutation)? {
                dropped.insert(model.node_ref(), model);
            }
        }
        Ok(Self::complete(base, run, dropped))
    }

    /// Applies the transitions an admitted run froze to the Models it was planned against.
    pub(in crate::registry) fn restore(
        domain: &DomainName,
        base: ModelIndex,
        transitions: &[TransactionModelTransition],
    ) -> Result<Self, Report<RegistryError>> {
        let mut run = PartialModelRun::starting_from(base.clone());
        let candidate = &mut run.models;
        let mut dropped = BTreeMap::new();
        for transition in transitions {
            match transition {
                TransactionModelTransition::Create { model } => {
                    let key = model.node_ref();
                    if candidate.contains(&key) {
                        return Err(Report::new(RegistryError::ConcurrentMutation {
                            domain: domain.as_str().to_string(),
                        }));
                    }
                    candidate.insert(model.as_ref().clone());
                }
                TransactionModelTransition::Replace { before, after } => {
                    let key = before.node_ref();
                    if after.node_ref() != key {
                        return Err(Report::new(RegistryError::InvalidTransactionPlan {
                            domain: domain.as_str().to_string(),
                        }));
                    }
                    if candidate.get(&key) != Some(before.as_ref()) {
                        return Err(Report::new(RegistryError::ConcurrentMutation {
                            domain: domain.as_str().to_string(),
                        }));
                    }
                    candidate.insert(after.as_ref().clone());
                }
                TransactionModelTransition::Drop { model } => {
                    let key = model.node_ref();
                    if candidate.get(&key) != Some(model.as_ref()) {
                        return Err(Report::new(RegistryError::ConcurrentMutation {
                            domain: domain.as_str().to_string(),
                        }));
                    }
                    let removed = candidate.remove(&key).verified(
                        "the admitted drop matched the Model in this same candidate index",
                    );
                    dropped.insert(key, removed);
                }
            }
        }
        Ok(Self::complete(base, run, dropped))
    }

    /// Ends a run whose every statement was applied.
    fn complete(
        base: ModelIndex,
        run: PartialModelRun,
        mut dropped: BTreeMap<NodeRef, Model>,
    ) -> Self {
        let result = run.models;
        dropped.retain(|node, _| !result.contains(node));
        Self {
            base,
            result,
            dropped,
        }
    }

    pub(in crate::registry) fn base(&self) -> &ModelIndex {
        &self.base
    }

    pub(in crate::registry) fn result(&self) -> &ModelIndex {
        &self.result
    }

    pub(in crate::registry) fn into_base(self) -> ModelIndex {
        self.base
    }

    pub(in crate::registry) fn into_result(self) -> ModelIndex {
        self.result
    }

    /// Refuses the run when a Model it leaves still names an entity it drops, naming every such
    /// Model. The answer reads the result alone, so the order of the statements cannot change it.
    /// When several dropped entities are still used, the first in kind and name order is reported.
    pub(in crate::registry) fn ensure_dropped_entities_are_unused(
        &self,
        domain: &DomainName,
    ) -> Result<(), Report<RegistryError>> {
        if self.dropped.is_empty() {
            return Ok(());
        }
        let dropped_members = self.dropped_placement_members();
        let mut users = BTreeMap::<&NodeRef, BTreeSet<ModelName>>::new();
        for model in self.result.models() {
            let references = ConfigurationReferences::of(model);
            for node in references.nodes() {
                if let Some((dropped, _)) = self.dropped.get_key_value(node) {
                    users.entry(dropped).or_default().insert(model.name());
                }
            }
            for member in references.placement_members() {
                if let Some(dropped) = dropped_members.get(member) {
                    users.entry(*dropped).or_default().insert(model.name());
                }
            }
        }
        let Some((dropped, users)) = users.first_key_value() else {
            return Ok(());
        };
        let blockers = users.iter().map(ModelName::as_str).collect::<Vec<_>>();
        Err(Report::new(RegistryError::DeleteInUse {
            domain: domain.as_str().to_string(),
            identifier: dropped.identifier.as_str().to_string(),
            blockers: blockers.join(", "),
        }))
    }

    /// The dropped runtime nodes a placement can still mean, by the name it writes. A name that an
    /// eligible Model of the result carries means that Model, whatever the run dropped.
    fn dropped_placement_members(&self) -> BTreeMap<ModelName, &NodeRef> {
        let mut members = BTreeMap::new();
        for (node, model) in &self.dropped {
            if is_placement_runtime_model(model) {
                members.insert(node.identifier.clone(), node);
            }
        }
        if members.is_empty() {
            return members;
        }
        for model in self.result.models() {
            if is_placement_runtime_model(model) {
                members.remove(&model.name());
            }
        }
        members
    }
}
