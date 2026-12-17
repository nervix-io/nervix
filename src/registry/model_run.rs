//! Applying one model run to a domain's Models.
//!
//! Layer: decisions.
//!
//! - **Owns.** The Models a run of mutations reaches statement by statement, and the checks that
//!   concern only the Models a statement addresses.
//! - **Depends on.** The vocabulary and the mutations of a run.
//! - **Must not know.** How a run is stored, scheduled or applied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use ahash::HashSet;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{
    CreateAvroWireSchema, CreateCorrelator, CreateDeduplicator, CreateEmitter, CreateGenerator,
    CreateInferencer, CreateIngestor, CreateJunction, CreateParametrizer, CreatePlacement,
    CreateReingestor, CreateRelay, CreateReorderer, CreateSchema, CreateWasmProcessor,
    CreateWindowProcessor, DomainName, Model, ModelIndex, ModelKind, NodeRef,
};
use nervix_recovery::Discarded as _;
use tracing::{info, warn};

use crate::registry::{
    domain_state::DomainState, error::RegistryError, graph::ensure_drop_targets_are_not_in_use,
    mutation::RegistryMutation,
};

/// The Models a run has reached while some of its statements are still to come.
#[derive(Debug, Clone)]
pub(in crate::registry) struct PartialModelRun {
    models: ModelIndex,
}

impl PartialModelRun {
    pub(in crate::registry) fn starting_from(base: ModelIndex) -> Self {
        Self { models: base }
    }

    pub(in crate::registry) fn into_models(self) -> ModelIndex {
        self.models
    }

    /// Applies one mutation of the run, `later` being the mutations written after it.
    pub(in crate::registry) fn apply(
        &mut self,
        domain: &DomainName,
        mutation: &RegistryMutation,
        later: &[RegistryMutation],
        allow_incomplete_candidate: bool,
    ) -> Result<(), Report<RegistryError>> {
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

                if !candidate.contains(&key) {
                    return Err(Report::new(RegistryError::NotFound {
                        domain: domain.as_str().to_string(),
                        identifier: drop.name.as_str().to_string(),
                    }));
                }
                let recreated_later = later.iter().any(|mutation| {
                    let RegistryMutation::Create(model) = mutation else {
                        return false;
                    };
                    model.node_ref() == key
                });
                if !allow_incomplete_candidate && !recreated_later {
                    let candidate_state = DomainState::build(domain, candidate)?;
                    ensure_drop_targets_are_not_in_use(
                        domain,
                        &candidate_state.graph,
                        &HashSet::from_iter([key.clone()]),
                    )?;
                }
                candidate.remove(&key).discarded(
                    "a candidate that never held the dropped entity is already in the state this \
                     removal wants",
                );
            }
        }
        Ok(())
    }
}
