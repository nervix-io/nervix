//! Where a failed operation's structured error goes.
//!
//! Layer: decisions.
//!
//! - **Owns.** Validating every message-error policy a model declares: the relay it targets, the
//!   branch that relay must carry, and the schema the error record is constructed against.
//! - **Depends on.** The schema rules and the graph's edges.
//! - **Must not know.** How an error record is emitted at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use ahash::{HashMap, HashSet};
use error_stack::Report;
use nervix_models::{
    CreateSchema, DomainName, MessageErrorPolicy, Model, ModelIndex, ModelKind, ModelName,
    NodeParametrization, NodeRef, ParametrizerName, ProcessorOutputs, RelayName, RouteConstruction,
    StructuredMessageError,
};
use nervix_vm::{
    CompileBinding, CompileOptions, OutputMode, SemanticScopePolicy,
    compile_program_with_options_for_bindings_with_sensitivity, lower_route_construction,
};
use petgraph::{graph::DiGraph, prelude::NodeIndex};

use crate::registry::{
    error::RegistryError,
    graph::{ActiveNode, EdgeKind, expect_kind},
    validation::{
        materialized_state::referenced_materialized_stream_bindings,
        parametrization::relay_parametrizer,
        processor::processor_first_input_relay,
        schema::{
            all_optional_binding_for_internal_schema, arrow_schema_for_internal_schema,
            compile_binding_with_internal_schema, expect_schema_model,
            readonly_binding_for_internal_schema, schema_sensitivity_for_internal_schema,
        },
        vm::udf_compile_options,
        wire::{ingestor_input_schema, schema_for_ack_model, schema_for_codec_model},
    },
};

pub(in crate::registry) fn add_message_error_policy_edges(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &mut DiGraph<ActiveNode, EdgeKind>,
    source: NodeIndex,
    policy: &MessageErrorPolicy,
) -> Result<(), Report<RegistryError>> {
    let MessageErrorPolicy::Dlq { relay, .. } = policy else {
        return Ok(());
    };
    let dlq = expect_kind(domain, identifier, models, indices, relay, ModelKind::Relay)?;
    graph.add_edge(dlq, source, EdgeKind::RequiredBy);
    graph.add_edge(source, dlq, EdgeKind::MessageError);
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct MessageErrorSchemas<'a> {
    input: Option<&'a CreateSchema>,
    left: Option<&'a CreateSchema>,
    right: Option<&'a CreateSchema>,
    partial_output: Option<&'a CreateSchema>,
    allow_header_reads: bool,
}

#[derive(Clone, Copy)]
struct MessageErrorValidationSite<'a> {
    domain: &'a DomainName,
    identifier: &'a ModelName,
    node_kind: ModelKind,
}

pub(in crate::registry) fn validate_model_message_error_policies(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    model: &Model,
) -> Result<(), Report<RegistryError>> {
    let site = MessageErrorValidationSite {
        domain,
        identifier,
        node_kind: model.kind(),
    };
    let validate_outputs =
        |outputs: &ProcessorOutputs,
         schemas: MessageErrorSchemas<'_>,
         expected_parametrizer: Option<&ParametrizerName>| {
            for output in outputs.outputs() {
                let partial_output =
                    schema_for_ack_model(domain, identifier, models, &output.relay)?;
                validate_message_error_policy(
                    site,
                    &output.relay,
                    models,
                    &output.message_error_policy,
                    MessageErrorSchemas {
                        partial_output: Some(partial_output),
                        ..schemas
                    },
                    expected_parametrizer,
                )?;
            }
            Ok::<(), Report<RegistryError>>(())
        };

    match model {
        Model::Ingestor(node) => {
            let input = ingestor_input_schema(domain, identifier, models, &node.input)?;
            validate_outputs(
                &node.output_routes,
                MessageErrorSchemas {
                    input: Some(input),
                    allow_header_reads: node.input.reads_headers(),
                    ..MessageErrorSchemas::default()
                },
                None,
            )
        }
        Model::Reingestor(node) => {
            let relay = processor_first_input_relay(
                domain,
                identifier,
                &node.from,
                "reingestor error input",
            )?;
            let input = schema_for_ack_model(domain, identifier, models, relay)?;
            let branch = relay_parametrizer(domain, identifier, models, relay)?;
            validate_outputs(
                &node.output_routes,
                MessageErrorSchemas {
                    input: Some(input),
                    ..MessageErrorSchemas::default()
                },
                branch,
            )
        }
        Model::Generator(node) => validate_outputs(
            &node.output_routes,
            MessageErrorSchemas::default(),
            node.parametrized_by.parametrizer(),
        ),
        Model::Inferencer(node) => {
            let relay = processor_first_input_relay(
                domain,
                identifier,
                &node.from,
                "inferencer error input",
            )?;
            let input = schema_for_ack_model(domain, identifier, models, relay)?;
            validate_outputs(
                &node.output_routes,
                MessageErrorSchemas {
                    input: Some(input),
                    ..MessageErrorSchemas::default()
                },
                node.parametrized_by.parametrizer(),
            )
        }
        Model::WasmProcessor(node) => {
            let relay = processor_first_input_relay(
                domain,
                identifier,
                &node.from,
                "WASM processor error input",
            )?;
            let input = schema_for_ack_model(domain, identifier, models, relay)?;
            validate_outputs(
                &node.output_routes,
                MessageErrorSchemas {
                    input: Some(input),
                    ..MessageErrorSchemas::default()
                },
                node.parametrized_by.parametrizer(),
            )
        }
        Model::Junction(node) => validate_transforming_processor_message_errors(
            site,
            models,
            &node.from,
            &node.output_routes,
            &node.parametrized_by,
            "junction error input",
        ),
        Model::Deduplicator(node) => validate_transforming_processor_message_errors(
            site,
            models,
            &node.from,
            &node.output_routes,
            &node.parametrized_by,
            "deduplicator error input",
        ),
        Model::Reorderer(node) => validate_transforming_processor_message_errors(
            site,
            models,
            &node.from,
            &node.output_routes,
            &node.parametrized_by,
            "reorderer error input",
        ),
        Model::WindowProcessor(node) => validate_outputs(
            &node.output_routes,
            MessageErrorSchemas::default(),
            node.parametrized_by.parametrizer(),
        ),
        Model::Correlator(node) => {
            let left_relay = processor_first_input_relay(
                domain,
                identifier,
                &node.left,
                "correlator left error input",
            )?;
            let right_relay = processor_first_input_relay(
                domain,
                identifier,
                &node.right,
                "correlator right error input",
            )?;
            validate_outputs(
                &node.output_routes,
                MessageErrorSchemas {
                    left: Some(schema_for_ack_model(
                        domain, identifier, models, left_relay,
                    )?),
                    right: Some(schema_for_ack_model(
                        domain,
                        identifier,
                        models,
                        right_relay,
                    )?),
                    ..MessageErrorSchemas::default()
                },
                node.parametrized_by.parametrizer(),
            )
        }
        Model::Emitter(node) => {
            let partial_output = emitter_partial_output_schema(domain, identifier, models, node)?;
            for input_relay in node.from.relays() {
                let input = schema_for_ack_model(domain, identifier, models, input_relay)?;
                let branch = relay_parametrizer(domain, identifier, models, input_relay)?;
                validate_message_error_policy(
                    site,
                    input_relay,
                    models,
                    &node.error_policies.message,
                    MessageErrorSchemas {
                        input: Some(input),
                        partial_output,
                        ..MessageErrorSchemas::default()
                    },
                    branch,
                )?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// The schema an emitter's error route reads as `partial_output`: the record its route builds,
/// which is its codec's for a codec body and its output schema for a client consumer emitter. An
/// emitter whose route builds no record offers none.
fn emitter_partial_output_schema<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    emitter: &nervix_models::CreateEmitter,
) -> Result<Option<&'a CreateSchema>, Report<RegistryError>> {
    if let Some(codec) = emitter.body.codec() {
        return schema_for_codec_model(domain, identifier, models, codec).map(Some);
    }
    let nervix_models::EmitterEntity::Client(nervix_models::ClientEmitter::Consumer(consumer)) =
        emitter.connector.as_ref()
    else {
        return Ok(None);
    };
    expect_schema_model(domain, identifier, models, &consumer.schema).map(Some)
}

fn validate_transforming_processor_message_errors(
    site: MessageErrorValidationSite<'_>,
    models: &ModelIndex,
    inputs: &nervix_models::ProcessorInputs,
    outputs: &ProcessorOutputs,
    branch: &NodeParametrization,
    input_label: &str,
) -> Result<(), Report<RegistryError>> {
    let MessageErrorValidationSite {
        domain, identifier, ..
    } = site;
    let relay = processor_first_input_relay(domain, identifier, inputs, input_label)?;
    let input = schema_for_ack_model(domain, identifier, models, relay)?;
    for output in outputs.outputs() {
        validate_message_error_policy(
            site,
            &output.relay,
            models,
            &output.message_error_policy,
            MessageErrorSchemas {
                input: Some(input),
                partial_output: Some(schema_for_ack_model(
                    domain,
                    identifier,
                    models,
                    &output.relay,
                )?),
                ..MessageErrorSchemas::default()
            },
            branch.parametrizer(),
        )?;
    }
    Ok(())
}

fn validate_message_error_policy(
    site: MessageErrorValidationSite<'_>,
    route: &RelayName,
    models: &ModelIndex,
    policy: &MessageErrorPolicy,
    schemas: MessageErrorSchemas<'_>,
    expected_parametrizer: Option<&ParametrizerName>,
) -> Result<(), Report<RegistryError>> {
    let MessageErrorValidationSite {
        domain,
        identifier,
        node_kind,
    } = site;
    let MessageErrorPolicy::Dlq { relay, assignments } = policy else {
        return Ok(());
    };
    let actual_branch = relay_parametrizer(domain, identifier, models, relay)?;
    if actual_branch != expected_parametrizer {
        let actual_branch = match actual_branch {
            Some(branch) => NodeParametrization::parametrized_by(branch.clone()),
            None => NodeParametrization::unparametrized(),
        };
        let expected_branch = match expected_parametrizer {
            Some(branch) => NodeParametrization::parametrized_by(branch.clone()),
            None => NodeParametrization::unparametrized(),
        };
        return Err(Report::new(RegistryError::MessageErrorBranchMismatch {
            domain: domain.clone(),
            node_kind,
            node: identifier.clone(),
            route: route.clone(),
            error_relay: relay.clone(),
            actual_branch,
            expected_branch,
        }));
    }

    let error_output = schema_for_ack_model(domain, identifier, models, relay)?;
    let parsed = lower_route_construction(
        &RouteConstruction {
            assignments: assignments.clone(),
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_write("error_output", "error_output"),
    )
    .map_err(|reason| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("message-error SET is invalid: {reason}"),
        })
    })?;
    let mut bindings = vec![compile_binding_with_internal_schema(
        CompileBinding::writable(
            "error_output",
            arrow_schema_for_internal_schema(error_output),
        ),
        error_output,
    )];
    if let Some(input) = schemas.input {
        bindings.push(readonly_binding_for_internal_schema("input", input));
    }
    if let Some(left) = schemas.left {
        bindings.push(readonly_binding_for_internal_schema("left", left));
    }
    if let Some(right) = schemas.right {
        bindings.push(readonly_binding_for_internal_schema("right", right));
    }
    if let Some(partial_output) = schemas.partial_output {
        bindings.push(all_optional_binding_for_internal_schema(
            "partial_output",
            partial_output,
        ));
    }
    bindings.push(CompileBinding::readonly(
        "error",
        StructuredMessageError::scope_arrow_schema(),
    ));
    let local_namespaces = HashSet::from_iter([
        "error_output".to_string(),
        "input".to_string(),
        "left".to_string(),
        "right".to_string(),
        "partial_output".to_string(),
        "error".to_string(),
    ]);
    bindings.extend(referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        &parsed,
        &local_namespaces,
        "message-error SET",
    )?);
    {
        let mapping_input = compile_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            arrow_schema_for_internal_schema(error_output),
            schema_sensitivity_for_internal_schema(error_output),
            bindings,
            udf_compile_options(
                models,
                CompileOptions {
                    output_mode: OutputMode::ExplicitOnly,
                    allow_header_reads: schemas.allow_header_reads,
                    ..CompileOptions::default()
                },
            ),
        );
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let message = error.current_context().message.clone();
                error.change_context(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!("message-error SET compile failed: {}", message),
                })
            }),
        }
    }?;
    Ok(())
}

pub(in crate::registry) fn add_output_message_error_policy_edges(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &mut DiGraph<ActiveNode, EdgeKind>,
    source: NodeIndex,
    outputs: &ProcessorOutputs,
) -> Result<(), Report<RegistryError>> {
    for output in outputs.outputs() {
        add_message_error_policy_edges(
            domain,
            identifier,
            models,
            indices,
            graph,
            source,
            &output.message_error_policy,
        )?;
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

    use nervix_models::{Assignment, AssignmentTarget, ParseAsType, SchemaField};

    use super::*;
    use crate::registry::{
        storage::Registry,
        test_fixtures::{
            branch, branch_schema, explicitly_unparametrized_relay, named, relay_parametrized_by,
            schema, temp_db_path, unparametrized_correlator,
        },
    };

    #[test]
    fn correlator_message_error_set_uses_structured_scopes_and_all_optional_partial_output() {
        fn error_schema() -> Model {
            Model::Schema(CreateSchema {
                labels: Default::default(),
                name: named("error_schema"),
                fields: vec![
                    SchemaField {
                        name: named("reference"),
                        ty: ParseAsType::String,
                        optional: false,
                        sensitive: false,
                    },
                    SchemaField {
                        name: named("fields"),
                        ty: ParseAsType::Vec {
                            element: Box::new(ParseAsType::String),
                        },
                        optional: false,
                        sensitive: false,
                    },
                    SchemaField {
                        name: named("attempted"),
                        ty: ParseAsType::String,
                        optional: false,
                        sensitive: false,
                    },
                ],
            })
        }

        let models_with_policy = |assignment_source: &str| {
            let Model::Correlator(mut correlator) = unparametrized_correlator(
                "match_events",
                "left_events",
                "right_events",
                "matched_events",
            ) else {
                unreachable!("helper must return correlator")
            };
            correlator.output_routes.routes[0].message_error_policy = MessageErrorPolicy::Dlq {
                relay: named("correlator_errors"),
                assignments: vec![
                    Assignment {
                        target: AssignmentTarget::bare(named("reference")),
                        value: nervix_plexus::parse_expression("error.reference")
                            .expect("error reference must parse"),
                    },
                    Assignment {
                        target: AssignmentTarget::bare(named("fields")),
                        value: nervix_plexus::parse_expression("error.fields")
                            .expect("error fields must parse"),
                    },
                    Assignment {
                        target: AssignmentTarget::bare(named("attempted")),
                        value: nervix_plexus::parse_expression(assignment_source)
                            .expect("attempted value must parse"),
                    },
                ],
            };
            vec![
                schema("event_schema"),
                error_schema(),
                explicitly_unparametrized_relay("left_events", "event_schema"),
                explicitly_unparametrized_relay("right_events", "event_schema"),
                explicitly_unparametrized_relay("matched_events", "event_schema"),
                explicitly_unparametrized_relay("correlator_errors", "error_schema"),
                Model::Correlator(correlator),
            ]
        };

        let valid_path = temp_db_path();
        Registry::open(&valid_path)
            .expect("registry should open")
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                models_with_policy("coalesce(partial_output.value, 'missing')"),
            )
            .expect("structured correlator error construction should validate");
        let _ = fs::remove_dir_all(valid_path);

        let invalid_path = temp_db_path();
        let error = Registry::open(&invalid_path)
            .expect("registry should open")
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                models_with_policy("input.value"),
            )
            .expect_err("correlator error construction must not expose input");
        assert!(format!("{error:?}").contains("input"));
        let _ = fs::remove_dir_all(invalid_path);
    }

    fn parsed(source: &str) -> Model {
        let statement = nervix_plexus::server_statement::parse_server_statement(source)
            .expect("test model should parse");
        let nervix_models::Statement::Create(create) = statement else {
            panic!("test source should create a model");
        };
        create
            .body
            .try_map_resource_versions(|resource, requested| match requested {
                nervix_models::RequestedResourceVersion::Number(version) => Ok(version),
                nervix_models::RequestedResourceVersion::Latest => Err(resource.clone()),
            })
            .expect("test sources name explicit resource versions")
    }

    #[test]
    fn a_client_consumer_error_route_reads_its_output_record_as_all_optional_partial_output() {
        let models_reading = |cents: &str| {
            vec![
                parsed("CREATE SCHEMA incoming (id STRING, amount I64);"),
                parsed("CREATE SCHEMA outgoing (id STRING, cents I64);"),
                parsed("CREATE SCHEMA failed_order (id STRING, amount I64, cents I64 OPTIONAL);"),
                parsed("CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;"),
                parsed("CREATE RELAY failed_orders SCHEMA failed_order UNPARAMETRIZED;"),
                parsed(&format!(
                    "CREATE CLIENT CONSUMER EMITTER app_output FROM orders TO SCHEMA outgoing \
                     MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s \
                     INHERIT id SET cents = input.amount * 100 BATCH MAX MESSAGES 16 MAX SIZE \
                     1MiB FLUSH IMMEDIATE ON MESSAGE ERROR SEND TO failed_orders SET id = \
                     input.id, amount = input.amount, cents = {cents} ON GENERAL ERROR LOG;"
                )),
            ]
        };
        let domain = DomainName::parse("default").expect("valid domain");

        let valid_path = temp_db_path();
        Registry::open(&valid_path)
            .expect("registry should open")
            .apply_batch(&domain, models_reading("partial_output.cents"))
            .expect("a client consumer error route reads the record its route built");
        let _ = fs::remove_dir_all(valid_path);

        let invalid_path = temp_db_path();
        let error = Registry::open(&invalid_path)
            .expect("registry should open")
            .apply_batch(&domain, models_reading("partial_output.amount"))
            .expect_err("partial_output holds only the fields of the output schema");
        assert!(format!("{error:?}").contains("partial_output"));
        let _ = fs::remove_dir_all(invalid_path);
    }

    #[test]
    fn message_error_relay_requires_the_exact_named_branch() {
        let Model::Correlator(mut correlator) = unparametrized_correlator(
            "match_events",
            "left_events",
            "right_events",
            "matched_events",
        ) else {
            unreachable!("helper must return correlator")
        };
        correlator.parametrized_by = NodeParametrization::parametrized_by(named("event_branch"));
        correlator.output_routes.routes[0].message_error_policy = MessageErrorPolicy::Dlq {
            relay: named("correlator_errors"),
            assignments: vec![Assignment {
                target: AssignmentTarget::bare(named("value")),
                value: nervix_plexus::parse_expression("left.value")
                    .expect("correlator error input must parse"),
            }],
        };
        let path = temp_db_path();
        let error = Registry::open(&path)
            .expect("registry should open")
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                vec![
                    schema("event_schema"),
                    schema("error_schema"),
                    branch_schema("branch_key", &["tenant"]),
                    branch("event_branch", "branch_key"),
                    branch("error_branch", "branch_key"),
                    relay_parametrized_by("left_events", "event_schema", "event_branch"),
                    relay_parametrized_by("right_events", "event_schema", "event_branch"),
                    relay_parametrized_by("matched_events", "event_schema", "event_branch"),
                    relay_parametrized_by("correlator_errors", "error_schema", "error_branch"),
                    Model::Correlator(correlator),
                ],
            )
            .expect_err("structurally equal but differently named branches must be rejected");

        let RegistryError::MessageErrorBranchMismatch {
            domain,
            node_kind,
            node,
            route,
            error_relay,
            actual_branch,
            expected_branch,
        } = error.current_context()
        else {
            panic!("expected a typed message error branch mismatch: {error:?}");
        };
        assert_eq!(domain.as_str(), "default");
        assert_eq!(*node_kind, ModelKind::Correlator);
        assert_eq!(node.as_str(), "match_events");
        assert_eq!(route.as_str(), "matched_events");
        assert_eq!(error_relay.as_str(), "correlator_errors");
        assert_eq!(
            actual_branch,
            &NodeParametrization::parametrized_by(named("error_branch"))
        );
        assert_eq!(
            expected_branch,
            &NodeParametrization::parametrized_by(named("event_branch"))
        );
        let _ = fs::remove_dir_all(path);
    }
}
