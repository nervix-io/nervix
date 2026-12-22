//! Which parametrization each relay carries and each node may read and write.
//!
//! Layer: decisions.
//!
//! - **Owns.** Inferring a relay's parametrization from its producers and checking that ordinary
//!   processor inputs share the processor's declared parametrization.
//! - **Depends on.** The parametrizer and schema Models and the graph's edges.
//! - **Must not know.** How a branch is materialized at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::time::Duration;

use ahash::{HashMap, HashSet};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt;
use nervix_models::{
    CorrelationTimeoutAction, CreateParametrizer, CreateSchema, DomainName, FieldName, Model,
    ModelIndex, ModelKind, ModelName, NodeParametrization, NodeRef, ParametrizerName,
    ProcessorOutput, ProcessorOutputs, ReingestorName, RelayName, RelayParametrization,
    ResolvedParametrization, RouteParametrization, SchemaName, parse_duration_text,
};
use nervix_vm::{
    CompileOptions, OutputMode, compile_program_with_options_for_bindings_with_sensitivity,
    lower_parametrization,
};
use petgraph::{graph::DiGraph, prelude::NodeIndex};
use sorted_vec::SortedSet;

use crate::registry::{
    domain_state::in_node_order,
    error::RegistryError,
    graph::{ActiveNode, EdgeKind, expect_kind},
    validation::{
        expression::{
            LookupHashMapRewriteResult, lookup_hash_map_bindings, rewrite_lookup_hash_map_program,
        },
        materialized_state::referenced_materialized_stream_bindings,
        schema::{
            arrow_schema_for_internal_schema, readonly_binding_for_internal_schema,
            schema_sensitivity_for_internal_schema, writable_binding_for_internal_schema,
        },
        vm::{BRANCH_NAMESPACE, udf_compile_options},
    },
};

pub(in crate::registry) fn validate_parametrizer_model(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    parametrizer: &CreateParametrizer,
) -> Result<(), Report<RegistryError>> {
    parse_branch_ttl(domain, identifier, &parametrizer.ttl)?;
    ensure_every_partition_has_a_branch(domain, identifier, parametrizer)?;
    ensure_branch_schema_exists(domain, identifier, models, parametrizer)
}

/// `MAX BRANCHES` is the parametrizer's total, which its partitions divide into their shares, and
/// every partition needs room for one branch. A count the declaration writes, direct or grouped
/// inherited, is checked here, before the commit; an automatic inherited count is observed after
/// it, so no statement can be refused for it.
fn ensure_every_partition_has_a_branch(
    domain: &DomainName,
    identifier: &ModelName,
    parametrizer: &CreateParametrizer,
) -> Result<(), Report<RegistryError>> {
    let Some(partitions) = parametrizer.partitions.declared_count() else {
        return Ok(());
    };
    if parametrizer.max_branches.get() >= u64::from(partitions.get()) {
        return Ok(());
    }
    Err(Report::new(RegistryError::BranchMaximumBelowPartitions {
        domain: domain.clone(),
        parametrizer: identifier.clone(),
        max_branches: parametrizer.max_branches,
        partitions,
    }))
}

fn parse_branch_ttl(
    domain: &DomainName,
    identifier: &ModelName,
    ttl: &str,
) -> Result<Duration, Report<RegistryError>> {
    parse_duration_text(ttl).map_err(|error| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("invalid branch ttl '{ttl}': {error}"),
        })
    })
}

fn ensure_branch_schema_exists(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    parametrizer: &CreateParametrizer,
) -> Result<(), Report<RegistryError>> {
    let Some(Model::Schema(schema)) = models.get(&NodeRef::new(
        ModelKind::Schema,
        parametrizer.schema.clone(),
    )) else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Schema.as_str(),
            reference: parametrizer.schema.as_str().to_string(),
        }));
    };

    for field in &schema.fields {
        if field.ty.contains_bytes() {
            return Err(Report::new(RegistryError::BranchFieldContainsBytes {
                domain: domain.clone(),
                parametrizer: identifier.clone(),
                field: field.name.clone(),
            }));
        }
    }

    Ok(())
}

pub(in crate::registry) fn relay_parametrizer<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    relay: &RelayName,
) -> Result<Option<&'a ParametrizerName>, Report<RegistryError>> {
    let Some(Model::Relay(relay_model)) =
        models.get(&NodeRef::new(ModelKind::Relay, relay.clone()))
    else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Relay.as_str(),
            reference: relay.as_str().to_string(),
        }));
    };
    Ok(relay_model.parametrization.parametrizer())
}

pub(in crate::registry) fn relay_branch_schema<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    relay: &RelayName,
) -> Result<Option<&'a CreateSchema>, Report<RegistryError>> {
    let Some(Model::Relay(relay_model)) =
        models.get(&NodeRef::new(ModelKind::Relay, relay.clone()))
    else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Relay.as_str(),
            reference: relay.as_str().to_string(),
        }));
    };
    let Some(parametrizer_ref) = relay_model.parametrization.parametrizer() else {
        return Ok(None);
    };
    let parametrizer = parametrizer_model(domain, identifier, models, parametrizer_ref)?;
    let Some(Model::Schema(schema)) = models.get(&NodeRef::new(
        ModelKind::Schema,
        parametrizer.schema.clone(),
    )) else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Schema.as_str(),
            reference: parametrizer.schema.as_str().to_string(),
        }));
    };
    Ok(Some(schema))
}

pub(in crate::registry) fn ensure_route_parametrization(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    output: &ProcessorOutput,
    input_schema: &CreateSchema,
    output_schema: &CreateSchema,
    input_parametrizations: Option<&HashMap<&ParametrizerName, &RelayName>>,
) -> Result<(), Report<RegistryError>> {
    let target_parametrizer = relay_parametrizer(domain, identifier, models, &output.relay)?;
    let Some(route_parametrization) = output.parametrization.as_ref() else {
        return Err(Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "TO output '{}' must declare PARAMETRIZED BY or UNPARAMETRIZED",
                output.relay.as_str()
            ),
        }));
    };

    let (parametrizer_ref, assignments) = match route_parametrization {
        RouteParametrization::Unparametrized => {
            if let Some(target_parametrizer) = target_parametrizer {
                return Err(Report::new(RegistryError::IncompatibleSchema {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!(
                        "TO output '{}' is PARAMETRIZED BY '{}', but the route declares \
                         UNPARAMETRIZED",
                        output.relay.as_str(),
                        target_parametrizer.as_str()
                    ),
                }));
            }
            return Ok(());
        }
        RouteParametrization::ParametrizedBy {
            parametrizer,
            assignments,
        } => (parametrizer, assignments),
    };

    if target_parametrizer != Some(parametrizer_ref) {
        return Err(Report::new(RegistryError::IncompatibleSchema {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "TO output '{}' must use its exact parametrizer '{}'",
                output.relay.as_str(),
                format_parametrization(target_parametrizer)
            ),
        }));
    }

    if let Some(input_parametrizations) = input_parametrizations
        && let Some(input) = input_parametrizations.get(parametrizer_ref).copied()
    {
        return Err(Report::new(
            RegistryError::ReingestorParametrizationConflict {
                domain: domain.clone(),
                reingestor: ReingestorName::from(identifier),
                input: input.clone(),
                output: output.relay.clone(),
                parametrization: parametrizer_ref.clone(),
            },
        ));
    }
    if assignments.is_empty() {
        return Err(Report::new(RegistryError::MissingBranchKeyAssignments {
            domain: domain.clone(),
            identifier: identifier.clone(),
            relay: output.relay.clone(),
            parametrization: parametrizer_ref.clone(),
        }));
    }

    let parametrizer = parametrizer_model(domain, identifier, models, parametrizer_ref)?;
    let branch_schema = schema_model(domain, identifier, models, &parametrizer.schema)?;
    let parsed = lower_parametrization(
        assignments,
        arrow_schema_for_internal_schema(branch_schema).as_ref(),
        arrow_schema_for_internal_schema(output_schema).as_ref(),
        arrow_schema_for_internal_schema(input_schema).as_ref(),
    )
    .change_context_lazy(|| RegistryError::LowerRouteParametrization {
        domain: domain.clone(),
        identifier: identifier.clone(),
        relay: output.relay.clone(),
    })?;
    let original_parsed = parsed.clone();
    let LookupHashMapRewriteResult {
        program: parsed,
        fields: lookup_fields,
    } = rewrite_lookup_hash_map_program(domain, identifier, models, &parsed)?;
    let mut bindings = vec![
        readonly_binding_for_internal_schema("input", input_schema),
        readonly_binding_for_internal_schema("output", output_schema),
        readonly_binding_for_internal_schema("message", output_schema),
        writable_binding_for_internal_schema(BRANCH_NAMESPACE, branch_schema),
    ];
    let local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "output".to_string(),
        "message".to_string(),
        BRANCH_NAMESPACE.to_string(),
    ]);
    bindings.extend(referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        &original_parsed,
        &local_namespaces,
        "parametrization",
    )?);
    bindings.extend(lookup_hash_map_bindings(lookup_fields));
    compile_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        arrow_schema_for_internal_schema(branch_schema),
        schema_sensitivity_for_internal_schema(branch_schema),
        bindings,
        udf_compile_options(
            models,
            CompileOptions {
                output_mode: OutputMode::ExplicitOnly,
                ..CompileOptions::default()
            },
        ),
    )
    .change_context_lazy(|| RegistryError::CompileRouteParametrization {
        domain: domain.clone(),
        identifier: identifier.clone(),
        relay: output.relay.clone(),
    })?;
    Ok(())
}

pub(in crate::registry) fn infer_stream_parametrizations(
    domain: &DomainName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &mut DiGraph<ActiveNode, EdgeKind>,
) -> Result<(), Report<RegistryError>> {
    let producer_ids = SortedSet::from_unsorted(
        models
            .iter()
            .filter_map(|(key, model)| {
                matches!(
                    model,
                    Model::Generator(_)
                        | Model::Inferencer(_)
                        | Model::Ingestor(_)
                        | Model::Reingestor(_)
                        | Model::Deduplicator(_)
                        | Model::Correlator(_)
                        | Model::Junction(_)
                        | Model::WindowProcessor(_)
                )
                .then_some(key.identifier.clone())
            })
            .collect::<Vec<_>>(),
    )
    .into_vec();

    let mut changed = true;
    while changed {
        changed = false;

        for producer_id in &producer_ids {
            let mut model = None;
            for kind in [
                ModelKind::Generator,
                ModelKind::Inferencer,
                ModelKind::WasmProcessor,
                ModelKind::Ingestor,
                ModelKind::Reingestor,
                ModelKind::Deduplicator,
                ModelKind::Junction,
                ModelKind::WindowProcessor,
            ] {
                if let Some(candidate) = models.get(&NodeRef::new(kind, producer_id.clone())) {
                    model = Some(candidate);
                    break;
                }
            }
            let Some(model) = model else {
                continue;
            };

            let proposed = match model {
                Model::Generator(generator) => {
                    let parametrization = resolve_parametrization(
                        domain,
                        producer_id,
                        models,
                        &generator.parametrized_by,
                    )?;
                    Some(
                        generator
                            .output_routes
                            .relays()
                            .cloned()
                            .map(|target| (target, parametrization.clone()))
                            .collect::<Vec<_>>(),
                    )
                }
                Model::Inferencer(processor) => {
                    let parametrization = resolve_parametrization(
                        domain,
                        producer_id,
                        models,
                        &processor.parametrized_by,
                    )?;
                    Some(
                        processor
                            .output_routes
                            .relays()
                            .cloned()
                            .map(|target| (target, parametrization.clone()))
                            .collect(),
                    )
                }
                Model::WasmProcessor(processor) => {
                    let parametrization = resolve_parametrization(
                        domain,
                        producer_id,
                        models,
                        &processor.parametrized_by,
                    )?;
                    Some(
                        processor
                            .output_routes
                            .relays()
                            .cloned()
                            .map(|target| (target, parametrization.clone()))
                            .collect(),
                    )
                }
                Model::Ingestor(ingestor) => Some(resolved_route_parametrizations(
                    domain,
                    producer_id,
                    models,
                    &ingestor.output_routes,
                )?),
                Model::Reingestor(reingestor) => Some(resolved_route_parametrizations(
                    domain,
                    producer_id,
                    models,
                    &reingestor.output_routes,
                )?),
                Model::Deduplicator(deduplicator) => {
                    let parametrization = resolve_parametrization(
                        domain,
                        producer_id,
                        models,
                        &deduplicator.parametrized_by,
                    )?;
                    Some(
                        deduplicator
                            .output_routes
                            .relays()
                            .cloned()
                            .map(|target| (target, parametrization.clone()))
                            .collect(),
                    )
                }
                Model::Correlator(correlator) => {
                    let parametrization = resolve_parametrization(
                        domain,
                        producer_id,
                        models,
                        &correlator.parametrized_by,
                    )?;
                    Some(
                        correlator
                            .output_routes
                            .relays()
                            .cloned()
                            .map(|target| (target, parametrization.clone()))
                            .collect(),
                    )
                }
                Model::Junction(junction) => {
                    let parametrization = resolve_parametrization(
                        domain,
                        producer_id,
                        models,
                        &junction.parametrized_by,
                    )?;
                    Some(
                        junction
                            .output_routes
                            .relays()
                            .cloned()
                            .map(|target| (target, parametrization.clone()))
                            .collect(),
                    )
                }
                Model::WindowProcessor(window_processor) => {
                    let parametrization = resolve_parametrization(
                        domain,
                        producer_id,
                        models,
                        &window_processor.parametrized_by,
                    )?;
                    Some(
                        window_processor
                            .output_routes
                            .relays()
                            .cloned()
                            .map(|target| (target, parametrization.clone()))
                            .collect(),
                    )
                }
                _ => None,
            };

            let Some(proposed_targets) = proposed else {
                continue;
            };

            for (target_relay, parametrization) in proposed_targets {
                changed |= assign_stream_parametrization(
                    domain,
                    producer_id,
                    &target_relay,
                    parametrization,
                    indices,
                    graph,
                )?;
            }
        }
    }

    Ok(())
}

pub(in crate::registry) fn validate_processing_parametrizations(
    domain: &DomainName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &DiGraph<ActiveNode, EdgeKind>,
) -> Result<(), Report<RegistryError>> {
    // Normal processors keep their input's parametrization: they must run under an explicit
    // relay parametrization. Only REINGESTOR may change parametrization and
    // only EMITTER may fan in across branches, so every processor source checked
    // here must already have an inferred parametrization.
    for (key, model) in in_node_order(models) {
        match model {
            Model::Generator(generator) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "generator",
                    models,
                    indices,
                    graph,
                };
                check.matches_relay(&generator.parametrized_by, &generator.materialized_relay)?;
                check.matches_outputs(&generator.parametrized_by, &generator.output_routes)?;
            }
            Model::Inferencer(processor) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "inferencer",
                    models,
                    indices,
                    graph,
                };
                for from_relay in processor.from.relays() {
                    check.matches_relay(&processor.parametrized_by, from_relay)?;
                }
                for dependency in &processor.materialized_state {
                    check.matches_relay(&processor.parametrized_by, &dependency.relay)?;
                }
                check.matches_outputs(&processor.parametrized_by, &processor.output_routes)?;
            }
            Model::WasmProcessor(processor) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "wasm processor",
                    models,
                    indices,
                    graph,
                };
                for from_relay in processor.from.relays() {
                    check.matches_relay(&processor.parametrized_by, from_relay)?;
                }
                for dependency in &processor.materialized_state {
                    check.matches_relay(&processor.parametrized_by, &dependency.relay)?;
                }
                check.matches_outputs(&processor.parametrized_by, &processor.output_routes)?;
            }
            Model::Deduplicator(deduplicator) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "deduplicator",
                    models,
                    indices,
                    graph,
                };
                for from_relay in deduplicator.from.relays() {
                    check.matches_relay(&deduplicator.parametrized_by, from_relay)?;
                }
                for dependency in &deduplicator.materialized_state {
                    check.matches_relay(&deduplicator.parametrized_by, &dependency.relay)?;
                }
                check
                    .matches_outputs(&deduplicator.parametrized_by, &deduplicator.output_routes)?;
            }
            Model::Correlator(correlator) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "correlator",
                    models,
                    indices,
                    graph,
                };
                for relay in correlator.left.relays() {
                    check.matches_relay(&correlator.parametrized_by, relay)?;
                }
                for relay in correlator.right.relays() {
                    check.matches_relay(&correlator.parametrized_by, relay)?;
                }
                if let CorrelationTimeoutAction::SendTo { relay } = &correlator.timeout_policy.left
                {
                    check.matches_relay(&correlator.parametrized_by, relay)?;
                }
                if let CorrelationTimeoutAction::SendTo { relay } = &correlator.timeout_policy.right
                {
                    check.matches_relay(&correlator.parametrized_by, relay)?;
                }
                for dependency in &correlator.materialized_state {
                    check.matches_relay(&correlator.parametrized_by, &dependency.relay)?;
                }
                check.matches_outputs(&correlator.parametrized_by, &correlator.output_routes)?;
            }
            Model::Reorderer(reorderer) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "reorderer",
                    models,
                    indices,
                    graph,
                };
                for from_relay in reorderer.from.relays() {
                    check.matches_relay(&reorderer.parametrized_by, from_relay)?;
                }
                for dependency in &reorderer.materialized_state {
                    check.matches_relay(&reorderer.parametrized_by, &dependency.relay)?;
                }
                check.matches_outputs(&reorderer.parametrized_by, &reorderer.output_routes)?;
            }
            Model::Reingestor(reingestor) => {
                for from_relay in reingestor.from.relays() {
                    ensure_processing_source_parametrization(
                        domain,
                        &key.identifier,
                        "reingestor",
                        from_relay,
                        indices,
                        graph,
                    )?;
                }
                if let Some(from_relay) = reingestor.from.first() {
                    for dependency in &reingestor.materialized_state {
                        ensure_relays_have_same_parametrization(
                            domain,
                            &key.identifier,
                            "reingestor materialized state",
                            from_relay,
                            &dependency.relay,
                            indices,
                            graph,
                        )?;
                    }
                }
            }
            Model::WindowProcessor(window_processor) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "window processor",
                    models,
                    indices,
                    graph,
                };
                for from_relay in window_processor.from.relays() {
                    check.matches_relay(&window_processor.parametrized_by, from_relay)?;
                }
                for dependency in &window_processor.materialized_state {
                    check.matches_relay(&window_processor.parametrized_by, &dependency.relay)?;
                }
                check.matches_outputs(
                    &window_processor.parametrized_by,
                    &window_processor.output_routes,
                )?;
            }
            Model::Junction(junction) => {
                let check = ProcessorParametrizationCheck {
                    domain,
                    identifier: &key.identifier,
                    model_kind: "junction",
                    models,
                    indices,
                    graph,
                };
                for from_relay in junction.from.relays() {
                    check.matches_relay(&junction.parametrized_by, from_relay)?;
                }
                for dependency in &junction.materialized_state {
                    check.matches_relay(&junction.parametrized_by, &dependency.relay)?;
                }
                check.matches_outputs(&junction.parametrized_by, &junction.output_routes)?;
            }
            Model::Emitter(emitter) => {
                for input_relay in emitter.from.relays() {
                    for dependency in &emitter.materialized_state {
                        ensure_relays_have_same_parametrization(
                            domain,
                            &key.identifier,
                            "emitter materialized state",
                            input_relay,
                            &dependency.relay,
                            indices,
                            graph,
                        )?;
                    }
                }
            }
            _ => {}
        }
    }

    Ok(())
}

struct ProcessorParametrizationCheck<'a> {
    domain: &'a DomainName,
    identifier: &'a ModelName,
    model_kind: &'a str,
    models: &'a ModelIndex,
    indices: &'a HashMap<NodeRef, NodeIndex>,
    graph: &'a DiGraph<ActiveNode, EdgeKind>,
}

impl ProcessorParametrizationCheck<'_> {
    fn matches_outputs(
        &self,
        parametrized_by: &NodeParametrization,
        outputs: &ProcessorOutputs,
    ) -> Result<(), Report<RegistryError>> {
        for output in outputs.outputs() {
            self.matches_relay(parametrized_by, &output.relay)?;
        }
        Ok(())
    }

    fn matches_relay(
        &self,
        parametrized_by: &NodeParametrization,
        relay: &RelayName,
    ) -> Result<(), Report<RegistryError>> {
        let declared =
            resolve_parametrization(self.domain, self.identifier, self.models, parametrized_by)?;
        let declared_fields = declared.field_names().cloned().collect::<Vec<_>>();
        let relay_parametrization = if let Some(relay_parametrization) =
            relay_parametrization(self.indices, self.graph, relay)
        {
            relay_parametrization
        } else if declared.is_unparametrized() {
            return Ok(());
        } else {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: self.domain.as_str().to_string(),
                identifier: self.identifier.as_str().to_string(),
                reason: format!(
                    "{} '{}' requires relay '{}' to have branch fields ({})",
                    self.model_kind,
                    self.identifier.as_str(),
                    relay.as_str(),
                    format_branch_fields(&declared_fields),
                ),
            }));
        };
        let relay_fields = relay_parametrization
            .field_names()
            .cloned()
            .collect::<Vec<_>>();

        if relay_parametrization.is_unparametrized() && !declared.is_unparametrized() {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: self.domain.as_str().to_string(),
                identifier: self.identifier.as_str().to_string(),
                reason: format!(
                    "{} '{}' requires relay '{}' to have branch fields ({})",
                    self.model_kind,
                    self.identifier.as_str(),
                    relay.as_str(),
                    format_branch_fields(&declared_fields),
                ),
            }));
        }

        if relay_fields != declared_fields {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: self.domain.as_str().to_string(),
                identifier: self.identifier.as_str().to_string(),
                reason: format!(
                    "{} '{}' branch fields ({}) do not match relay '{}' branch fields ({})",
                    self.model_kind,
                    self.identifier.as_str(),
                    format_branch_fields(&declared_fields),
                    relay.as_str(),
                    format_branch_fields(&relay_fields),
                ),
            }));
        }

        if relay_parametrization.parametrizer() != declared.parametrizer() {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: self.domain.as_str().to_string(),
                identifier: self.identifier.as_str().to_string(),
                reason: format!(
                    "{} '{}' parametrizer '{}' does not match relay '{}' parametrizer '{}'",
                    self.model_kind,
                    self.identifier.as_str(),
                    format_parametrization(declared.parametrizer()),
                    relay.as_str(),
                    format_parametrization(relay_parametrization.parametrizer()),
                ),
            }));
        }

        if relay_parametrization == declared {
            return Ok(());
        }

        Err(Report::new(RegistryError::IncompatibleSchema {
            domain: self.domain.as_str().to_string(),
            identifier: self.identifier.as_str().to_string(),
            reason: format!(
                "{} '{}' branch schema does not match relay '{}' branch schema",
                self.model_kind,
                self.identifier.as_str(),
                relay.as_str(),
            ),
        }))
    }
}

fn ensure_processing_source_parametrization(
    domain: &DomainName,
    identifier: &ModelName,
    model_kind: &str,
    relay: &RelayName,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &DiGraph<ActiveNode, EdgeKind>,
) -> Result<(), Report<RegistryError>> {
    let Some(index) = indices.get(&NodeRef::new(ModelKind::Relay, relay.clone())) else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: "relay",
            reference: relay.as_str().to_string(),
        }));
    };
    let Some(node) = graph.node_weight(*index) else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: "relay",
            reference: relay.as_str().to_string(),
        }));
    };
    if node.resolved_parametrization.is_some() {
        return Ok(());
    }

    Err(Report::new(RegistryError::IncompatibleSchema {
        domain: domain.as_str().to_string(),
        identifier: identifier.as_str().to_string(),
        reason: format!(
            "{} '{}' requires relay '{}' to declare PARAMETRIZED BY or UNPARAMETRIZED",
            model_kind,
            identifier.as_str(),
            relay.as_str(),
        ),
    }))
}

fn ensure_relays_have_same_parametrization(
    domain: &DomainName,
    identifier: &ModelName,
    context: &str,
    left: &RelayName,
    right: &RelayName,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &DiGraph<ActiveNode, EdgeKind>,
) -> Result<(), Report<RegistryError>> {
    let left_parametrization = relay_parametrization(indices, graph, left);
    let right_parametrization = relay_parametrization(indices, graph, right);
    let compatible = left_parametrization == right_parametrization;
    if compatible {
        return Ok(());
    }
    Err(Report::new(RegistryError::IncompatibleSchema {
        domain: domain.as_str().to_string(),
        identifier: identifier.as_str().to_string(),
        reason: format!(
            "{context} requires relay '{}' and materialized relay '{}' to use the same exact \
             parametrization",
            left, right
        ),
    }))
}

fn relay_parametrization(
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &DiGraph<ActiveNode, EdgeKind>,
    relay: &RelayName,
) -> Option<ResolvedParametrization> {
    let index = indices.get(&NodeRef::new(ModelKind::Relay, relay.clone()))?;
    let node = graph.node_weight(*index)?;
    let Model::Relay(_) = node.config.as_ref() else {
        return None;
    };
    node.resolved_parametrization.clone()
}

pub(in crate::registry) trait ParametrizerReference {
    fn parametrizer_ref(&self) -> Option<&ParametrizerName>;
}

impl ParametrizerReference for NodeParametrization {
    fn parametrizer_ref(&self) -> Option<&ParametrizerName> {
        self.parametrizer()
    }
}

impl ParametrizerReference for RelayParametrization {
    fn parametrizer_ref(&self) -> Option<&ParametrizerName> {
        self.parametrizer()
    }
}

impl ParametrizerReference for RouteParametrization {
    fn parametrizer_ref(&self) -> Option<&ParametrizerName> {
        self.parametrizer()
    }
}

fn resolved_route_parametrizations(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    outputs: &ProcessorOutputs,
) -> Result<Vec<(RelayName, ResolvedParametrization)>, Report<RegistryError>> {
    outputs
        .outputs()
        .map(|output| {
            let Some(route_parametrization) = output.parametrization.as_ref() else {
                return Err(Report::new(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!(
                        "TO output '{}' must declare PARAMETRIZED BY or UNPARAMETRIZED",
                        output.relay.as_str()
                    ),
                }));
            };
            Ok((
                output.relay.clone(),
                resolve_parametrization(domain, identifier, models, route_parametrization)?,
            ))
        })
        .collect()
}

pub(in crate::registry) fn resolve_parametrization(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    parametrized_by: &dyn ParametrizerReference,
) -> Result<ResolvedParametrization, Report<RegistryError>> {
    let Some(parametrizer_ref) = parametrized_by.parametrizer_ref() else {
        return Ok(ResolvedParametrization::unparametrized());
    };
    let parametrizer = parametrizer_model(domain, identifier, models, parametrizer_ref)?;
    let schema = schema_model(domain, identifier, models, &parametrizer.schema)?
        .definition()
        .to_owned();
    Ok(match parametrizer.partitions.direct_layout() {
        Some(partitions) => {
            ResolvedParametrization::parametrized(parametrizer_ref.clone(), schema, partitions)
        }
        None => ResolvedParametrization::awaiting_topology(parametrizer_ref.clone(), schema),
    })
}

pub(in crate::registry) fn parametrizer_model<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    parametrizer_ref: &ParametrizerName,
) -> Result<&'a CreateParametrizer, Report<RegistryError>> {
    let Some(Model::Parametrizer(parametrizer)) = models.get(&NodeRef::new(
        ModelKind::Parametrizer,
        parametrizer_ref.clone(),
    )) else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Parametrizer.as_str(),
            reference: parametrizer_ref.as_str().to_string(),
        }));
    };
    Ok(parametrizer)
}

fn schema_model<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    schema_ref: &SchemaName,
) -> Result<&'a CreateSchema, Report<RegistryError>> {
    let Some(Model::Schema(schema)) =
        models.get(&NodeRef::new(ModelKind::Schema, schema_ref.clone()))
    else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Schema.as_str(),
            reference: schema_ref.as_str().to_string(),
        }));
    };
    Ok(schema)
}

pub(in crate::registry) fn model_parametrization(
    model: &Model,
) -> Option<&dyn ParametrizerReference> {
    match model {
        Model::Generator(generator) => Some(&generator.parametrized_by),
        Model::Inferencer(processor) => Some(&processor.parametrized_by),
        Model::WasmProcessor(processor) => Some(&processor.parametrized_by),
        Model::Deduplicator(deduplicator) => Some(&deduplicator.parametrized_by),
        Model::Correlator(correlator) => Some(&correlator.parametrized_by),
        Model::Junction(junction) => Some(&junction.parametrized_by),
        Model::Reorderer(reorderer) => Some(&reorderer.parametrized_by),
        Model::WindowProcessor(window_processor) => Some(&window_processor.parametrized_by),
        _ => None,
    }
}

fn assign_stream_parametrization(
    domain: &DomainName,
    producer: &ModelName,
    relay: &RelayName,
    parametrization: ResolvedParametrization,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &mut DiGraph<ActiveNode, EdgeKind>,
) -> Result<bool, Report<RegistryError>> {
    let index = *indices
        .get(&NodeRef::new(ModelKind::Relay, relay.clone()))
        .verified(
            "the relay reference was validated above, and every validated relay has a graph node",
        );
    let node = graph.node_weight_mut(index).verified(
        "the relay reference was validated above, and every validated relay has a graph node",
    );

    match &node.resolved_parametrization {
        None => {
            node.resolved_parametrization = Some(parametrization);
            Ok(true)
        }
        Some(existing) if existing == &parametrization => Ok(false),
        Some(existing) if existing.field_names().eq(parametrization.field_names()) => {
            if existing.parametrizer() != parametrization.parametrizer() {
                return Err(Report::new(RegistryError::IncompatibleSchema {
                    domain: domain.as_str().to_string(),
                    identifier: producer.as_str().to_string(),
                    reason: format!(
                        "stream '{}' receives conflicting parametrizer names: existing '{}' vs \
                         producer '{}' with '{}'",
                        relay.as_str(),
                        format_parametrization(existing.parametrizer()),
                        producer.as_str(),
                        format_parametrization(parametrization.parametrizer()),
                    ),
                }));
            }
            Err(Report::new(RegistryError::IncompatibleSchema {
                domain: domain.as_str().to_string(),
                identifier: producer.as_str().to_string(),
                reason: format!(
                    "stream '{}' receives conflicting branch schemas from producer '{}'",
                    relay.as_str(),
                    producer.as_str(),
                ),
            }))
        }
        Some(existing) => Err(Report::new(RegistryError::IncompatibleSchema {
            domain: domain.as_str().to_string(),
            identifier: producer.as_str().to_string(),
            reason: format!(
                "stream '{}' receives conflicting branch fields: existing ({}) vs producer '{}' \
                 with ({})",
                relay.as_str(),
                format_branch_fields(&existing.field_names().cloned().collect::<Vec<_>>()),
                producer.as_str(),
                format_branch_fields(&parametrization.field_names().cloned().collect::<Vec<_>>()),
            ),
        })),
    }
}

pub(in crate::registry) fn format_parametrization(parametrizer: Option<&ParametrizerName>) -> &str {
    match parametrizer {
        Some(name) => name.as_str(),
        None => "UNPARAMETRIZED",
    }
}

fn format_branch_fields(parametrized_by: &[FieldName]) -> String {
    if parametrized_by.is_empty() {
        "(none)".to_string()
    } else {
        parametrized_by
            .iter()
            .map(|name| name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

pub(in crate::registry) fn add_route_parametrizer_edges(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &mut DiGraph<ActiveNode, EdgeKind>,
    source: NodeIndex,
    outputs: &ProcessorOutputs,
) -> Result<(), Report<RegistryError>> {
    for output in outputs.outputs() {
        let Some(parametrizer_ref) = output
            .parametrization
            .as_ref()
            .and_then(RouteParametrization::parametrizer)
        else {
            continue;
        };
        let parametrizer_node = expect_kind(
            domain,
            identifier,
            models,
            indices,
            parametrizer_ref,
            ModelKind::Parametrizer,
        )?;
        graph.add_edge(parametrizer_node, source, EdgeKind::RequiredBy);
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::fs;

    use meticulous::ResultExt as _;
    use nervix_models::{
        AckMode, Assignment, AssignmentTarget, AssignmentTargetScope, ClusterNodeName,
        CreateGenerator, CreateIngestor, CreateReingestor, CreateWireSchema, ErrorArms, Expression,
        FieldReference, FieldScope, FlushPolicy, IngestorEntity, JsonType, KafkaIngestMode,
        KafkaIngestor, KafkaOffsetMode, KafkaTopicIngestor, MaterializedRelayState, ParseAsType,
        ProcessorInputs, SchemaField, WireSchemaField, WireSchemaName,
    };
    use nervix_primitives::sync::Arc;
    use nonzero_ext::nonzero;

    use super::*;
    use crate::registry::{
        storage::Registry,
        test_fixtures::{
            TOO_LONG_DURATION_TEXT, branch_schema, branch_schema_with_types, client_model, codec,
            deduplicator, ingestor_with_params, junction, named, parametrized_by, parametrizer,
            parametrizer_for_relay, parametrizer_name_for_relay, processor, reingestor, relay,
            relay_parametrized_by, relay_parametrized_by_relay_parametrizer,
            relay_parametrized_like, schema, temp_db_path, unparametrized_ingestor, wire_schema,
            with_inherit_all, with_output_parametrization, with_processor_parametrization,
        },
    };

    #[test]
    fn branch_ttl_says_why_its_text_names_no_duration() {
        let domain = named::<DomainName>("default");
        let identifier = named::<ModelName>("by_tenant");
        for (ttl, why) in [
            ("oops", "expected number at 0"),
            (
                TOO_LONG_DURATION_TEXT,
                "it is longer than a duration can be",
            ),
        ] {
            let error = parse_branch_ttl(&domain, &identifier, ttl)
                .expect_err("the branch TTL names no duration");
            let expected = format!("invalid branch ttl '{ttl}': {why}");
            assert!(
                matches!(
                    error.current_context(),
                    RegistryError::InvalidModel { reason, .. } if reason == &expected
                ),
                "{error:?}"
            );
        }
    }

    #[test]
    fn branch_schema_rejects_nested_bytes_with_field_identity() {
        let domain = named::<DomainName>("binary_domain");
        let parametrizer = CreateParametrizer {
            labels: Default::default(),
            name: named("by_blob"),
            schema: named("binary_branch_schema"),
            ttl: "5m".to_string(),
            partitions: nervix_models::ParametrizerPartitions::ONE,
            max_branches: nonzero_ext::nonzero!(1024u64),
        };
        let models = ModelIndex::from_iter([branch_schema_with_types(
            "binary_branch_schema",
            &[(
                "key",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::Bytes),
                },
            )],
        )]);
        let result = validate_parametrizer_model(
            &domain,
            &ModelName::from(&parametrizer.name),
            &models,
            &parametrizer,
        );
        let Err(error) = result else {
            panic!("a BYTES element cannot become part of a branch key");
        };
        assert!(matches!(
            error.current_context(),
            RegistryError::BranchFieldContainsBytes { field, .. } if field.as_str() == "key"
        ));
    }

    #[test]
    fn every_declared_partition_needs_room_for_one_branch() {
        let domain = named::<DomainName>("payments");
        let models = ModelIndex::from_iter([branch_schema_with_types(
            "tenant_branch",
            &[("tenant", ParseAsType::String)],
        )]);
        let four = nonzero_ext::nonzero!(4u16);
        for (partitions, max_branches, refused) in [
            (
                nervix_models::ParametrizerPartitions::Direct(four),
                nonzero_ext::nonzero!(3u64),
                true,
            ),
            (
                nervix_models::ParametrizerPartitions::InheritedGrouped(four),
                nonzero_ext::nonzero!(3u64),
                true,
            ),
            (
                nervix_models::ParametrizerPartitions::Direct(four),
                nonzero_ext::nonzero!(4u64),
                false,
            ),
            (
                nervix_models::ParametrizerPartitions::InheritedGrouped(four),
                nonzero_ext::nonzero!(5u64),
                false,
            ),
            // An automatic count is observed after the commit, so nothing refuses it here.
            (
                nervix_models::ParametrizerPartitions::Inherited,
                nonzero_ext::nonzero!(1u64),
                false,
            ),
        ] {
            let parametrizer = CreateParametrizer {
                labels: Default::default(),
                name: named("by_tenant"),
                schema: named("tenant_branch"),
                ttl: "5m".to_string(),
                partitions,
                max_branches,
            };
            let result = validate_parametrizer_model(
                &domain,
                &ModelName::from(&parametrizer.name),
                &models,
                &parametrizer,
            );
            match result {
                Err(error) if refused => {
                    assert!(
                        matches!(
                            error.current_context(),
                            RegistryError::BranchMaximumBelowPartitions {
                                max_branches: refused_maximum,
                                partitions: refused_partitions,
                                ..
                            } if *refused_maximum == max_branches && *refused_partitions == four
                        ),
                        "{error:?}"
                    );
                    assert_eq!(
                        error.current_context().to_string(),
                        "parametrizer 'by_tenant' in domain 'payments' declares MAX BRANCHES 3 \
                         for 4 partitions; every partition needs room for at least one branch"
                    );
                }
                Ok(()) if !refused => {}
                other => panic!("{partitions} with MAX BRANCHES {max_branches}: {other:?}"),
            }
        }
    }

    #[test]
    fn assign_stream_parametrization_preserves_exact_identity_and_schema() {
        let domain: DomainName = named("default");
        let producer: ModelName = named("producer");
        let relay_name: RelayName = named("events");
        let parametrizer_name: ParametrizerName = named("by_tenant");
        let branch_schema = CreateSchema {
            labels: Default::default(),
            name: named("tenant_branch_schema"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        };
        let parametrization = ResolvedParametrization::parametrized(
            parametrizer_name.clone(),
            branch_schema.clone(),
            nervix_models::ResolvedParametrizerPartitions::ONE,
        );
        let mut graph = DiGraph::<ActiveNode, EdgeKind>::new();
        let relay_index = graph.add_node(ActiveNode {
            ingestor_units: None,
            emitter_units: None,
            declared_units: crate::registry::unit_placement::DeclaredUnits::One,
            identifier: named("events"),
            kind: ModelKind::Relay,
            config: Arc::new(relay("events", "event_schema")),
            resolved_parametrization: None,
        });
        let mut indices = HashMap::default();
        indices.insert(
            NodeRef::new(ModelKind::Relay, relay_name.clone()),
            relay_index,
        );

        let changed = assign_stream_parametrization(
            &domain,
            &producer,
            &relay_name,
            parametrization.clone(),
            &indices,
            &mut graph,
        )
        .expect("the first producer should establish the relay's parametrization");
        assert!(changed);
        assert_eq!(
            graph
                .node_weight(relay_index)
                .expect("the relay node should remain present")
                .resolved_parametrization,
            Some(parametrization.clone())
        );

        let changed = assign_stream_parametrization(
            &domain,
            &producer,
            &relay_name,
            parametrization,
            &indices,
            &mut graph,
        )
        .expect("an identical branch should be accepted");
        assert!(!changed);

        let sensitive_schema = CreateSchema {
            labels: Default::default(),
            name: branch_schema.name.clone(),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: true,
            }],
        };
        let schema_error = assign_stream_parametrization(
            &domain,
            &producer,
            &relay_name,
            ResolvedParametrization::parametrized(
                parametrizer_name,
                sensitive_schema,
                nervix_models::ResolvedParametrizerPartitions::ONE,
            ),
            &indices,
            &mut graph,
        )
        .expect_err("a conflicting branch schema should be rejected");
        assert!(format!("{schema_error}").contains("conflicting branch schemas"));

        let identity_error = assign_stream_parametrization(
            &domain,
            &producer,
            &relay_name,
            ResolvedParametrization::parametrized(
                named("by_account"),
                branch_schema,
                nervix_models::ResolvedParametrizerPartitions::ONE,
            ),
            &indices,
            &mut graph,
        )
        .expect_err("a conflicting parametrizer should be rejected");
        assert!(format!("{identity_error}").contains("conflicting parametrizer names"));
    }

    #[test]
    fn apply_batch_accepts_unparametrized_ingestor_without_branch_schema() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("kafka_main"),
                    relay("notifications", "event_schema"),
                    unparametrized_ingestor("ing", "notifications", "event_codec", "kafka_main"),
                ],
            )
            .expect("unparametrized ingestor should not require a branch schema");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let relay = graph
            .node(ModelKind::Relay, &named("notifications"))
            .expect("relay should exist");
        assert_eq!(
            relay.resolved_parametrization,
            Some(ResolvedParametrization::unparametrized())
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_parametrization_value_type_mismatch() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: named("event_schema"),
                        fields: vec![SchemaField {
                            name: named("value"),
                            ty: ParseAsType::String,
                            optional: false,
                            sensitive: false,
                        }],
                    }),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    relay_parametrized_by_relay_parametrizer("events", "event_schema"),
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: named("value_branch"),
                        fields: vec![SchemaField {
                            name: named("value"),
                            ty: ParseAsType::U32,
                            optional: false,
                            sensitive: false,
                        }],
                    }),
                    parametrizer_for_relay("events", "value_branch"),
                    client_model("kafka_main"),
                    ingestor_with_params(
                        "events_in",
                        "events",
                        "event_codec",
                        "kafka_main",
                        &["value"],
                    ),
                ],
            )
            .expect_err("branch value type mismatch must fail");

        assert_eq!(
            err.current_context(),
            &RegistryError::CompileRouteParametrization {
                domain: domain.clone(),
                identifier: named("events_in"),
                relay: named("events"),
            },
        );
        let cause = err
            .downcast_ref::<nervix_vm::CompileError>()
            .assured("the registry error retains the compiler's type mismatch");
        assert_eq!(cause.code, nervix_vm::CompileErrorCode::TypeMismatch);
        assert_eq!(
            cause.message,
            "SET field 'value' has expression type Utf8, expected declared output type UInt32"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_parametrized_by_fields_missing_from_schema() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
                    branch_schema("missing_key_branch", &["missing_key"]),
                    parametrizer_for_relay("notifications", "missing_key_branch"),
                    ingestor_with_params(
                        "ing",
                        "notifications",
                        "event_codec",
                        "broker_in",
                        &["missing_key"],
                    ),
                ],
            )
            .expect_err("missing branch field should fail");

        assert_eq!(
            err.current_context(),
            &RegistryError::LowerRouteParametrization {
                domain: domain.clone(),
                identifier: named("ing"),
                relay: named("notifications"),
            },
        );
        let cause = err
            .downcast_ref::<nervix_vm::FrontendError>()
            .assured("the registry error retains the frontend's missing field");
        assert_eq!(
            cause.kind,
            nervix_vm::FrontendErrorKind::UnknownFinalizedOutputField {
                field: named("missing_key")
            },
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_incomplete_ingestor_parametrization() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![
                            SchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::I64,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    Model::WireJsonSchema(CreateWireSchema {
                        labels: Default::default(),
                        name: WireSchemaName::parse("event_wire").expect("valid identifier"),
                        strictness: Default::default(),
                        fields: vec![
                            WireSchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: JsonType::Integer,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                        ],
                    }),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    client_model("broker_in_2"),
                    relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
                    branch_schema_with_types(
                        "tenant_user_id_branch",
                        &[
                            ("tenant", ParseAsType::String),
                            ("user_id", ParseAsType::I64),
                        ],
                    ),
                    parametrizer_for_relay("notifications", "tenant_user_id_branch"),
                    ingestor_with_params(
                        "ing_a",
                        "notifications",
                        "event_codec",
                        "broker_in",
                        &["tenant", "user_id"],
                    ),
                    Model::Ingestor(CreateIngestor {
                        labels: Default::default(),
                        name: named("ing_b"),
                        output_routes: with_output_parametrization(
                            with_inherit_all(ProcessorOutputs::single(named("notifications")))
                                .with_flush_policy(FlushPolicy::Each {
                                    interval: "100ms".to_string(),
                                    max_batch_size: "1MiB".to_string(),
                                }),
                            RouteParametrization::ParametrizedBy {
                                parametrizer: parametrizer_name_for_relay("notifications"),
                                assignments: vec![Assignment {
                                    target: AssignmentTarget {
                                        scope: AssignmentTargetScope::Bare,
                                        field: named("user_id"),
                                    },
                                    value: Expression::Field(FieldReference::scoped(
                                        FieldScope::Message,
                                        named("user_id"),
                                    )),
                                }],
                            },
                        ),
                        input: nervix_models::IngestorInput::Transport(
                            nervix_models::TransportIngestorInput {
                                source: IngestorEntity::Kafka(KafkaIngestor::Topic(
                                    KafkaTopicIngestor {
                                        client: named("broker_in_2"),
                                        topic: named("notifications"),
                                        offset_mode: KafkaOffsetMode::ConsumerGroup {
                                            group: named("cg"),
                                            start_at: nervix_models::IngestStartPosition::Earliest,
                                        },
                                        instances: nervix_models::IngestorInstances::Count(
                                            nonzero!(1u64),
                                        ),
                                        mode: KafkaIngestMode::AckSequential {
                                            timeout: "30s".to_string(),
                                            retry_policy: nervix_models::RetryPolicy {
                                                backoff: "200ms".to_string(),
                                                max_backoff: "5s".to_string(),
                                            },
                                        },
                                        rate_limits: nervix_models::RateLimits::NONE,
                                        quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                    },
                                )),
                                codec: named("event_codec"),
                            },
                        ),
                        timestamp_source: None,
                        error_arms: nervix_models::ErrorArms::NONE,
                        filter_where: None,
                    }),
                ],
            )
            .expect_err("every required branch field must be initialized");

        assert!(matches!(
            err.current_context(),
            RegistryError::LowerRouteParametrization { relay, .. } if relay.as_str() == "notifications"
        ));
        assert!(
            format!("{err:#}").contains("required branch field 'tenant' remains uninitialized"),
            "unexpected error: {err:#}"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_ingestor_branch_name_mismatch_with_same_schema() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");
        let Model::Ingestor(mut ingestor) = ingestor_with_params(
            "ing",
            "notifications",
            "event_codec",
            "broker_in",
            &["value"],
        ) else {
            unreachable!("ingestor helper must build an ingestor model")
        };
        let Some(RouteParametrization::ParametrizedBy {
            parametrizer: ingestor_branch,
            ..
        }) = &mut ingestor.output_routes.routes[0].parametrization
        else {
            unreachable!("ingestor helper must build a parametrized ingestor")
        };
        *ingestor_branch = named("branch_b");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    relay_parametrized_by("notifications", "event_schema", "branch_a"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer("branch_a", "value_branch"),
                    parametrizer("branch_b", "value_branch"),
                    Model::Ingestor(ingestor),
                ],
            )
            .expect_err("differently named ingestor and relay parametrizers must be incompatible");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
        assert!(
            format!("{err}").contains("must use its exact parametrizer 'branch_a'"),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_processor_crossing_same_schema_parametrizer_names() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");
        let Model::Deduplicator(mut processor) = processor("project", "input", "output") else {
            unreachable!("processor helper must build a deduplicator model")
        };
        processor.parametrized_by = NodeParametrization::parametrized_by(named("branch_b"));

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    relay_parametrized_by("input", "event_schema", "branch_a"),
                    relay_parametrized_by("output", "event_schema", "branch_b"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer("branch_a", "value_branch"),
                    parametrizer("branch_b", "value_branch"),
                    Model::Deduplicator(processor),
                ],
            )
            .expect_err("normal processors must not cross differently named parametrizers");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
        assert!(
            format!("{err}").contains(
                "parametrizer 'branch_b' does not match relay 'input' parametrizer 'branch_a'"
            ),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_generator_crossing_same_schema_parametrizer_names() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");
        let Model::Relay(mut input) = relay_parametrized_by("input", "event_schema", "branch_a")
        else {
            unreachable!("relay helper must build a relay model")
        };
        input.materialized_state = Some(MaterializedRelayState::LastByTimestamp);

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    Model::Relay(input),
                    relay_parametrized_by("output", "event_schema", "branch_b"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer("branch_a", "value_branch"),
                    parametrizer("branch_b", "value_branch"),
                    Model::Generator(CreateGenerator {
                        labels: Default::default(),
                        name: named("generate"),
                        materialized_relay: named("input"),
                        parametrized_by: NodeParametrization::parametrized_by(named("branch_b")),
                        each: "100ms"
                            .parse()
                            .assured("the fixture cadence is a positive duration"),
                        output_routes: ProcessorOutputs::new(vec![ProcessorOutput {
                            relay: named("output"),
                            construction: nervix_plexus::parse_route_construction(
                                "SET value = relay_state.input.value",
                            )
                            .expect("generator route must parse"),
                            flush_policy: Some(FlushPolicy::Immediate),
                            error_arms: ErrorArms::NONE,
                            parametrization: None,
                        }]),
                    }),
                ],
            )
            .expect_err("generators must not cross differently named parametrizers");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
        assert!(
            format!("{err}").contains(
                "generator 'generate' parametrizer 'branch_b' does not match relay 'input' \
                 parametrizer 'branch_a'"
            ),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_infers_stream_parametrization_through_deduplicator_chain() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![
                            SchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::I64,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    Model::WireJsonSchema(CreateWireSchema {
                        labels: Default::default(),
                        name: WireSchemaName::parse("event_wire").expect("valid identifier"),
                        strictness: Default::default(),
                        fields: vec![
                            WireSchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: JsonType::Integer,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                        ],
                    }),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
                    relay_parametrized_like("projected", "event_schema", "notifications"),
                    branch_schema("value_branch", &["value"]),
                    branch_schema_with_types(
                        "tenant_user_id_branch",
                        &[
                            ("tenant", ParseAsType::String),
                            ("user_id", ParseAsType::I64),
                        ],
                    ),
                    parametrizer_for_relay("notifications", "tenant_user_id_branch"),
                    ingestor_with_params(
                        "ing",
                        "notifications",
                        "event_codec",
                        "broker_in",
                        &["tenant", "user_id"],
                    ),
                    with_processor_parametrization(processor(
                        "project",
                        "notifications",
                        "projected",
                    )),
                ],
            )
            .expect("graph with inherited branch fields should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let projected = graph
            .node(
                ModelKind::Relay,
                &ModelName::from(&RelayName::parse("projected").expect("valid relay name")),
            )
            .expect("projected relay should exist");

        assert_eq!(
            projected
                .resolved_parametrization
                .as_ref()
                .expect("projected relay should be parametrized")
                .field_names()
                .map(|name| name.as_str())
                .collect::<Vec<_>>(),
            vec!["tenant", "user_id"]
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_infers_stream_parametrization_through_reingestor_outputs() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![
                            SchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::I64,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    Model::WireJsonSchema(CreateWireSchema {
                        labels: Default::default(),
                        name: WireSchemaName::parse("event_wire").expect("valid identifier"),
                        strictness: Default::default(),
                        fields: vec![
                            WireSchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: JsonType::Integer,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                        ],
                    }),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    relay_parametrized_by(
                        "notifications",
                        "event_schema",
                        parametrizer_name_for_relay("notifications").as_str(),
                    ),
                    relay_parametrized_by("errors", "event_schema", "by_route_logs"),
                    relay_parametrized_by("warnings", "event_schema", "by_route_logs"),
                    relay_parametrized_by("info", "event_schema", "by_route_logs"),
                    branch_schema_with_types(
                        "tenant_user_id_branch",
                        &[
                            ("tenant", ParseAsType::String),
                            ("user_id", ParseAsType::I64),
                        ],
                    ),
                    parametrizer_for_relay("notifications", "tenant_user_id_branch"),
                    ingestor_with_params(
                        "ing",
                        "notifications",
                        "event_codec",
                        "broker_in",
                        &["tenant", "user_id"],
                    ),
                    parametrizer("by_route_logs", "tenant_user_id_branch"),
                    Model::Reingestor(CreateReingestor {
                        labels: Default::default(),
                        name: named("route_logs"),
                        from: ProcessorInputs::single(named("notifications")),
                        output_routes: with_output_parametrization(
                            with_inherit_all(ProcessorOutputs::new(vec![
                                ProcessorOutput {
                                    relay: named("errors"),
                                    construction: nervix_plexus::parse_route_construction(
                                        r#"WHERE input.value = "error""#,
                                    )
                                    .expect("route construction must parse"),
                                    flush_policy: None,
                                    error_arms: ErrorArms::NONE,
                                    parametrization: None,
                                },
                                ProcessorOutput {
                                    relay: named("warnings"),
                                    construction: nervix_plexus::parse_route_construction(
                                        r#"WHERE input.value = "warn""#,
                                    )
                                    .expect("route construction must parse"),
                                    flush_policy: None,
                                    error_arms: ErrorArms::NONE,
                                    parametrization: None,
                                },
                                ProcessorOutput::new(named("info")),
                            ]))
                            .with_flush_policy(FlushPolicy::Each {
                                interval: "100ms".to_string(),
                                max_batch_size: "1MiB".to_string(),
                            }),
                            parametrized_by("route_logs", &["tenant", "user_id"]),
                        ),
                        mode: AckMode::Attached,
                        filter_where: None,
                        materialized_state: Vec::new(),
                        error_arms: nervix_models::ErrorArms::NONE,
                    }),
                ],
            )
            .expect("reingestor graph should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");

        for relay_name in ["errors", "warnings", "info"] {
            let relay = graph
                .node(
                    ModelKind::Relay,
                    &ModelName::from(&RelayName::parse(relay_name).expect("valid identifier")),
                )
                .expect("routed relay should exist");

            assert_eq!(
                relay
                    .resolved_parametrization
                    .as_ref()
                    .expect("routed relay should be parametrized")
                    .field_names()
                    .map(|name| name.as_str())
                    .collect::<Vec<_>>(),
                vec!["tenant", "user_id"]
            );
        }

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_deduplicator_without_explicit_upstream_parametrization_alias() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer_for_relay("notifications", "value_branch"),
                    relay("notifications", "event_schema"),
                    relay_parametrized_like("projected", "event_schema", "notifications"),
                    processor("project", "notifications", "projected"),
                ],
            )
            .expect_err("deduplicator without upstream branch fields should fail");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
        assert!(
            format!("{err}").contains(
                "deduplicator 'project' requires relay 'notifications' to have branch fields",
            ),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_infers_stream_parametrization_through_deduplicators() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let changes = registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("notification").expect("valid identifier"),
                        fields: vec![
                            SchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("transaction_id").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    Model::WireJsonSchema(CreateWireSchema {
                        labels: Default::default(),
                        name: WireSchemaName::parse("event_wire").expect("valid identifier"),
                        strictness: Default::default(),
                        fields: vec![
                            WireSchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("transaction_id").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                        ],
                    }),
                    codec("event_codec", "notification"),
                    client_model("broker_in"),
                    relay_parametrized_by_relay_parametrizer("notifications", "notification"),
                    relay_parametrized_like("deduped", "notification", "notifications"),
                    branch_schema("value_branch", &["value"]),
                    branch_schema("tenant_branch", &["tenant"]),
                    parametrizer_for_relay("notifications", "tenant_branch"),
                    ingestor_with_params(
                        "ing",
                        "notifications",
                        "event_codec",
                        "broker_in",
                        &["tenant"],
                    ),
                    with_processor_parametrization(deduplicator(
                        "dedup",
                        "notifications",
                        "deduped",
                        "notifications.transaction_id",
                        "10m",
                    )),
                ],
            )
            .expect("graph with deduplicator branch fields should succeed");

        let schedule = changes
            .graph
            .expect("graph should be present")
            .schedule_for_domain(
                &domain,
                &[ClusterNodeName::parse("node-1").expect("valid name")],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name")
                ]),
            )
            .assured("the fixture topology resolves");
        let deduped = &schedule.schedule.nodes[&NodeRef::new(
            ModelKind::Relay,
            named::<nervix_models::ModelName>("deduped"),
        )];
        assert_eq!(
            deduped
                .resolved_parametrization
                .as_ref()
                .expect("scheduled relay should have resolved parametrization")
                .field_names()
                .map(FieldName::as_str)
                .collect::<Vec<_>>(),
            vec!["tenant"]
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_deduplicator_without_explicit_upstream_parametrization() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer_for_relay("notifications", "value_branch"),
                    relay("notifications", "event_schema"),
                    relay_parametrized_like("deduped", "event_schema", "notifications"),
                    deduplicator(
                        "dedup",
                        "notifications",
                        "deduped",
                        "notifications.value",
                        "10m",
                    ),
                ],
            )
            .expect_err("deduplicator without upstream branch fields should fail");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
        assert!(
            format!("{err}").contains(
                "deduplicator 'dedup' requires relay 'notifications' to have branch fields",
            ),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_constructs_reingestor_target_parametrization() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![
                            SchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::I64,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    Model::WireJsonSchema(CreateWireSchema {
                        labels: Default::default(),
                        name: WireSchemaName::parse("event_wire").expect("valid identifier"),
                        strictness: Default::default(),
                        fields: vec![
                            WireSchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: JsonType::Integer,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                        ],
                    }),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
                    relay_parametrized_by_relay_parametrizer(
                        "tenant_notifications",
                        "event_schema",
                    ),
                    branch_schema_with_types(
                        "tenant_user_id_branch",
                        &[
                            ("tenant", ParseAsType::String),
                            ("user_id", ParseAsType::I64),
                        ],
                    ),
                    branch_schema("tenant_branch", &["tenant"]),
                    parametrizer_for_relay("notifications", "tenant_user_id_branch"),
                    parametrizer_for_relay("tenant_notifications", "tenant_branch"),
                    ingestor_with_params(
                        "ing",
                        "notifications",
                        "event_codec",
                        "broker_in",
                        &["tenant", "user_id"],
                    ),
                    reingestor(
                        "tenant_partition",
                        "notifications",
                        "tenant_notifications",
                        &["tenant"],
                    ),
                ],
            )
            .expect("graph with reingestor branch fields should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let target = graph
            .node(
                ModelKind::Relay,
                &ModelName::from(
                    &RelayName::parse("tenant_notifications").expect("valid relay name"),
                ),
            )
            .expect("target relay should exist");

        assert_eq!(
            target
                .resolved_parametrization
                .as_ref()
                .expect("target relay should be parametrized")
                .field_names()
                .map(|name| name.as_str())
                .collect::<Vec<_>>(),
            vec!["tenant"]
        );
        assert_eq!(
            target
                .resolved_parametrization
                .as_ref()
                .and_then(ResolvedParametrization::schema)
                .map(|schema| schema.name.as_str()),
            Some("tenant_branch")
        );

        let dataflow_graph = graph.to_dataflow_graph(domain.as_str());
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
        assert_eq!(parametrizations.get("ingestor:ing"), Some(&None));
        assert_eq!(
            parametrizations.get("reingestor:tenant_partition"),
            Some(&None)
        );
        assert_eq!(
            parametrizations.get("relay:tenant_notifications"),
            Some(&Some(("by_tenant_notifications", "tenant_branch")))
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_accepts_reingestor_from_unparametrized_source_to_parametrized_target() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![
                            SchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::U32,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    branch_schema("tenant_branch", &["tenant"]),
                    parametrizer_for_relay("tenant_notifications", "tenant_branch"),
                    relay("notifications", "event_schema"),
                    relay_parametrized_by_relay_parametrizer(
                        "tenant_notifications",
                        "event_schema",
                    ),
                    reingestor(
                        "tenant_partition",
                        "notifications",
                        "tenant_notifications",
                        &["tenant"],
                    ),
                ],
            )
            .expect("reingestor may repartition an explicitly unparametrized source");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let source = graph
            .node(ModelKind::Relay, &named("notifications"))
            .expect("source relay should exist");
        assert_eq!(
            source.resolved_parametrization,
            Some(ResolvedParametrization::unparametrized())
        );

        let target = graph
            .node(ModelKind::Relay, &named("tenant_notifications"))
            .expect("target relay should exist");
        assert_eq!(
            target
                .resolved_parametrization
                .as_ref()
                .expect("target relay should be parametrized")
                .field_names()
                .map(|name| name.as_str())
                .collect::<Vec<_>>(),
            vec!["tenant"]
        );
        assert_eq!(
            target
                .resolved_parametrization
                .as_ref()
                .and_then(ResolvedParametrization::schema)
                .map(|schema| schema.name.as_str()),
            Some("tenant_branch")
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_junction_without_explicit_upstream_parametrization() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer_for_relay("left", "value_branch"),
                    relay("left", "event_schema"),
                    relay("right", "event_schema"),
                    relay_parametrized_like("merged", "event_schema", "left"),
                    junction("join_streams", &["left", "right"], "merged"),
                ],
            )
            .expect_err("junction without upstream branch fields should fail");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
        assert!(
            format!("{err}")
                .contains("junction 'join_streams' requires relay 'left' to have branch fields"),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn apply_batch_rejects_incompatible_branches_for_one_relay() {
        let path = temp_db_path();
        let registry = Registry::open(&path).expect("registry should open");
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![
                            SchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::I64,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: nervix_models::ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    Model::WireJsonSchema(CreateWireSchema {
                        labels: Default::default(),
                        name: WireSchemaName::parse("event_wire").expect("valid identifier"),
                        strictness: Default::default(),
                        fields: vec![
                            WireSchemaField {
                                name: FieldName::parse("tenant").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("user_id").expect("valid identifier"),
                                ty: JsonType::Integer,
                                optional: false,
                            },
                            WireSchemaField {
                                name: FieldName::parse("value").expect("valid identifier"),
                                ty: JsonType::String,
                                optional: false,
                            },
                        ],
                    }),
                    codec("event_codec", "event_schema"),
                    client_model("broker_in"),
                    client_model("broker_in_2"),
                    relay_parametrized_by_relay_parametrizer("left", "event_schema"),
                    relay_parametrized_by_relay_parametrizer("right", "event_schema"),
                    relay_parametrized_like("merged", "event_schema", "left"),
                    branch_schema("value_branch", &["value"]),
                    branch_schema("tenant_branch", &["tenant"]),
                    parametrizer_for_relay("left", "tenant_branch"),
                    ingestor_with_params(
                        "ing_left",
                        "left",
                        "event_codec",
                        "broker_in",
                        &["tenant"],
                    ),
                    branch_schema_with_types("user_id_branch", &[("user_id", ParseAsType::I64)]),
                    parametrizer_for_relay("right", "user_id_branch"),
                    ingestor_with_params(
                        "ing_right",
                        "right",
                        "event_codec",
                        "broker_in_2",
                        &["user_id"],
                    ),
                    with_processor_parametrization(processor("left_proc", "left", "merged")),
                    with_processor_parametrization(processor("right_proc", "right", "merged")),
                ],
            )
            .expect_err("one relay cannot receive incompatible branches");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
        assert!(
            format!("{err}").contains("conflicting branch fields"),
            "unexpected error: {err}"
        );

        let _ = fs::remove_dir_all(path);
    }
}
