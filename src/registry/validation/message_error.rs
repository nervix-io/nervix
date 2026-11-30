//! Which error arm handles a failed operation's structured error, and where the arm sends it.
//!
//! Layer: decisions.
//!
//! - **Owns.** Validating every error arm a model declares: that an error can reach it, the scopes
//!   its condition and records read, the relays it sends to, the branch such a relay must carry,
//!   and the schema an error record is constructed against.
//! - **Depends on.** The schema rules and the graph's edges.
//! - **Must not know.** How an error is handled or a record is emitted at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use ahash::{HashMap, HashSet};
use error_stack::{Report, ResultExt as _};
use nervix_models::{
    Assignment, CreateSchema, DomainName, ErrorArmAction, ErrorArmPosition, ErrorArms, Expression,
    Model, ModelIndex, ModelKind, ModelName, NodeParametrization, NodeRef, ParametrizerName,
    ProcessorOutputs, RelayName, RouteConstruction, StructuredMessageError,
};
use nervix_primitives::sync::StdArc;
use nervix_vm::{
    CompileBinding, CompileOptions, OutputMode, SchemaSensitivity, SemanticScopePolicy,
    compile_program_with_options_for_bindings_with_sensitivity, lower_route_construction,
    program::{Program, SpannedNode},
};
use petgraph::{graph::DiGraph, prelude::NodeIndex};

use crate::registry::{
    error::{ErrorArmPart, RegistryError},
    graph::{ActiveNode, EdgeKind, expect_kind},
    message_error_plan::lower_error_condition,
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

/// Adds the edges of every relay the arms of one route or emitter send to.
pub(in crate::registry) fn add_error_arm_edges(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &mut DiGraph<ActiveNode, EdgeKind>,
    source: NodeIndex,
    arms: &ErrorArms,
) -> Result<(), Report<RegistryError>> {
    for relay in arms.send_relays() {
        let error_relay =
            expect_kind(domain, identifier, models, indices, relay, ModelKind::Relay)?;
        graph.add_edge(error_relay, source, EdgeKind::RequiredBy);
        graph.add_edge(source, error_relay, EdgeKind::MessageError);
    }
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

/// One arm of a node's list, as a diagnostic names it.
#[derive(Clone, Copy)]
struct ErrorArmSite<'a> {
    node: MessageErrorValidationSite<'a>,
    route: &'a RelayName,
    arm: ErrorArmPosition,
}

impl ErrorArmSite<'_> {
    /// The refusal of `part` of this arm, whose reason is the report beneath it.
    fn refusal(self, part: ErrorArmPart) -> RegistryError {
        RegistryError::InvalidErrorArm {
            domain: self.node.domain.clone(),
            node_kind: self.node.node_kind,
            node: self.node.identifier.clone(),
            route: self.route.clone(),
            arm: self.arm,
            part,
        }
    }
}

pub(in crate::registry) fn validate_model_error_arms(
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
                validate_error_arms(
                    site,
                    &output.relay,
                    models,
                    &output.error_arms,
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
                validate_error_arms(
                    site,
                    input_relay,
                    models,
                    &node.error_arms,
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

/// The schema an emitter's error arms read as `partial_output`: the record its route builds,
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
        validate_error_arms(
            site,
            &output.relay,
            models,
            &output.error_arms,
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

/// Refuses a list of arms that holds one no error reaches, or an arm whose condition or records the
/// graph cannot evaluate.
fn validate_error_arms(
    site: MessageErrorValidationSite<'_>,
    route: &RelayName,
    models: &ModelIndex,
    arms: &ErrorArms,
    schemas: MessageErrorSchemas<'_>,
    expected_parametrizer: Option<&ParametrizerName>,
) -> Result<(), Report<RegistryError>> {
    if let Some(unreachable) = arms.unreachable_arm() {
        return Err(
            Report::new(unreachable).change_context(RegistryError::UnreachableErrorArm {
                domain: site.domain.clone(),
                node_kind: site.node_kind,
                node: site.identifier.clone(),
                route: route.clone(),
            }),
        );
    }
    for (position, arm) in arms.numbered() {
        let arm_site = ErrorArmSite {
            node: site,
            route,
            arm: position,
        };
        if let Some(condition) = &arm.where_clause {
            validate_error_condition(arm_site, models, condition, schemas)?;
        }
        for action in arm.actions() {
            match action {
                ErrorArmAction::SendTo { relay, assignments } => validate_error_record(
                    arm_site,
                    models,
                    relay,
                    assignments,
                    schemas,
                    expected_parametrizer,
                )?,
                ErrorArmAction::Log | ErrorArmAction::Drop => {}
            }
        }
    }
    Ok(())
}

/// Refuses a `WHERE` that is not a condition over the scopes of its arm.
fn validate_error_condition(
    site: ErrorArmSite<'_>,
    models: &ModelIndex,
    condition: &Expression,
    schemas: MessageErrorSchemas<'_>,
) -> Result<(), Report<RegistryError>> {
    let refusal = || site.refusal(ErrorArmPart::Where);
    let lowered = lower_error_condition(condition).change_context_lazy(refusal)?;
    compile_error_program(
        site.node,
        models,
        &lowered,
        ErrorProgramOutput::Condition,
        schemas,
        refusal,
    )
}

/// Refuses a `SEND TO` whose relay cannot take the records of its branch, or whose `SET` does not
/// construct one.
fn validate_error_record(
    site: ErrorArmSite<'_>,
    models: &ModelIndex,
    relay: &RelayName,
    assignments: &[Assignment],
    schemas: MessageErrorSchemas<'_>,
    expected_parametrizer: Option<&ParametrizerName>,
) -> Result<(), Report<RegistryError>> {
    let MessageErrorValidationSite {
        domain,
        identifier,
        node_kind,
    } = site.node;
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
            route: site.route.clone(),
            error_relay: relay.clone(),
            actual_branch,
            expected_branch,
        }));
    }

    let refusal = || {
        site.refusal(ErrorArmPart::SendTo {
            relay: relay.clone(),
        })
    };
    let error_output = schema_for_ack_model(domain, identifier, models, relay)?;
    let lowered = lower_route_construction(
        &RouteConstruction {
            assignments: assignments.to_vec(),
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_write("error_output", "error_output"),
    )
    .change_context_lazy(refusal)?;
    compile_error_program(
        site.node,
        models,
        &lowered,
        ErrorProgramOutput::Record(error_output),
        schemas,
        refusal,
    )
}

/// What a program of an error arm produces.
#[derive(Clone, Copy)]
enum ErrorProgramOutput<'a> {
    /// The record an error relay of this schema takes.
    Record(&'a CreateSchema),
    /// Whether the arm handles the error.
    Condition,
}

/// Compiles one program of an error arm against every scope an arm reads, or says with `refusal`
/// why the arm cannot run it.
fn compile_error_program(
    node: MessageErrorValidationSite<'_>,
    models: &ModelIndex,
    program: &SpannedNode<Program>,
    output: ErrorProgramOutput<'_>,
    schemas: MessageErrorSchemas<'_>,
    refusal: impl Fn() -> RegistryError,
) -> Result<(), Report<RegistryError>> {
    let MessageErrorValidationSite {
        domain, identifier, ..
    } = node;
    // A condition constructs nothing, so its output namespace holds no field.
    let (output_schema, output_sensitivity) = match output {
        ErrorProgramOutput::Record(schema) => (
            arrow_schema_for_internal_schema(schema),
            schema_sensitivity_for_internal_schema(schema),
        ),
        ErrorProgramOutput::Condition => (
            StdArc::new(arrow_schema::Schema::empty()),
            SchemaSensitivity::default(),
        ),
    };
    let output_binding = CompileBinding::writable("error_output", output_schema.clone());
    let mut bindings = vec![match output {
        ErrorProgramOutput::Record(schema) => {
            compile_binding_with_internal_schema(output_binding, schema)
        }
        ErrorProgramOutput::Condition => output_binding,
    }];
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
    let materialized = referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        program,
        &local_namespaces,
        "error arm",
    )
    .change_context_lazy(&refusal)?;
    bindings.extend(materialized);
    compile_program_with_options_for_bindings_with_sensitivity(
        program,
        output_schema,
        output_sensitivity,
        bindings,
        udf_compile_options(
            models,
            CompileOptions {
                output_mode: OutputMode::ExplicitOnly,
                allow_header_reads: schemas.allow_header_reads,
                ..CompileOptions::default()
            },
        ),
    )
    .change_context_lazy(refusal)?;
    Ok(())
}

pub(in crate::registry) fn add_output_error_arm_edges(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    indices: &HashMap<NodeRef, NodeIndex>,
    graph: &mut DiGraph<ActiveNode, EdgeKind>,
    source: NodeIndex,
    outputs: &ProcessorOutputs,
) -> Result<(), Report<RegistryError>> {
    for output in outputs.outputs() {
        add_error_arm_edges(
            domain,
            identifier,
            models,
            indices,
            graph,
            source,
            &output.error_arms,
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

    use nervix_models::{ParseAsType, SchemaField};

    use super::*;
    use crate::registry::{
        storage::Registry,
        test_fixtures::{
            branch, branch_schema, error_arms, explicitly_unparametrized_relay, named,
            relay_parametrized_by, schema, temp_db_path, unparametrized_correlator,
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

        let models_with_arms = |assignment_source: &str| {
            let Model::Correlator(mut correlator) = unparametrized_correlator(
                "match_events",
                "left_events",
                "right_events",
                "matched_events",
            ) else {
                unreachable!("helper must return correlator")
            };
            correlator.output_routes.routes[0].error_arms = error_arms(&format!(
                "ON ANY ERROR SEND TO correlator_errors SET reference = error.reference, fields = \
                 error.fields, attempted = {assignment_source}"
            ));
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
                models_with_arms("coalesce(partial_output.value, 'missing')"),
            )
            .expect("structured correlator error construction should validate");
        let _ = fs::remove_dir_all(valid_path);

        let invalid_path = temp_db_path();
        let error = Registry::open(&invalid_path)
            .expect("registry should open")
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                models_with_arms("input.value"),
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
                     1MiB FLUSH IMMEDIATE ON ANY ERROR SEND TO failed_orders SET id = input.id, \
                     amount = input.amount, cents = {cents} ON GENERAL ERROR LOG;"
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
        correlator.output_routes.routes[0].error_arms =
            error_arms("ON ANY ERROR SEND TO correlator_errors SET value = left.value");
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

    /// A graph of one junction, whose input, output and error relays are unparametrized, that
    /// writes `arms` on its route.
    fn junction_with(arms: &str) -> Vec<Model> {
        vec![
            parsed("CREATE SCHEMA reading (id STRING, amount I64, secret STRING SENSITIVE);"),
            parsed("CREATE SCHEMA total (id STRING, ratio I64);"),
            parsed("CREATE SCHEMA failure (id STRING, ratio I64 OPTIONAL);"),
            parsed("CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;"),
            parsed("CREATE RELAY totals SCHEMA total UNPARAMETRIZED;"),
            parsed("CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;"),
            parsed("CREATE RELAY audited SCHEMA failure UNPARAMETRIZED;"),
            parsed(&format!(
                "CREATE JUNCTION handling FROM readings UNPARAMETRIZED TO totals INHERIT id SET \
                 ratio = 10 / input.amount FLUSH IMMEDIATE {arms};"
            )),
        ]
    }

    /// The registry's verdict on a batch that creates `models`.
    fn applied(models: Vec<Model>) -> Result<(), Report<RegistryError>> {
        let path = temp_db_path();
        let applied = Registry::open(&path)
            .expect("registry should open")
            .apply_batch(&DomainName::parse("default").expect("valid domain"), models);
        let _ = fs::remove_dir_all(path);
        applied.map(|_| ())
    }

    fn refused(arms: &str) -> Report<RegistryError> {
        applied(junction_with(arms)).expect_err("the arms must be refused")
    }

    #[test]
    fn an_arm_no_error_reaches_is_refused_with_the_arm_that_covers_it() {
        applied(junction_with(
            "ON LIMIT ERROR WHERE input.amount = 1 DROP ON LIMIT ERROR LOG ON REJECTED ERROR DROP \
             ON ANY ERROR RETHROW",
        ))
        .expect("every arm handles an error the arms above it leave");

        for (arms, unreachable, covered_by) in [
            ("ON LIMIT ERROR LOG ON DESTINATION LIMIT ERROR DROP", 1, 0),
            (
                "ON CODEC ERROR LOG ON REJECTED ERROR DROP ON EVALUATION ERROR WHERE input.amount \
                 = 1 RETHROW",
                2,
                1,
            ),
            ("ON ANY ERROR RETHROW ON ANY ERROR DROP", 1, 0),
        ] {
            let error = refused(arms);
            let RegistryError::UnreachableErrorArm {
                node_kind,
                node,
                route,
                ..
            } = error.current_context()
            else {
                panic!("expected a typed unreachable arm: {error:?}");
            };
            assert_eq!(*node_kind, ModelKind::Junction);
            assert_eq!(node.as_str(), "handling");
            assert_eq!(route.as_str(), "totals");
            let beneath = error
                .downcast_ref::<nervix_models::UnreachableErrorArm>()
                .expect("the arms are named beneath the refusal");
            assert_eq!(beneath.position, ErrorArmPosition::of_index(unreachable));
            assert_eq!(beneath.covered_by, ErrorArmPosition::of_index(covered_by));
        }
    }

    #[test]
    fn a_where_is_a_condition_over_the_scopes_of_its_arm() {
        for condition in [
            "input.amount = 0 AND error.class = 'evaluation' AND partial_output.id = 'a'",
            // A condition emits nothing, so it may read a sensitive field.
            "input.secret = 'known'",
            "error.external_code = '23505' OR coalesce(error.external_code, '') = ''",
        ] {
            applied(junction_with(&format!(
                "ON ANY ERROR WHERE {condition} DROP"
            )))
            .unwrap_or_else(|error| panic!("{condition}: {error:?}"));
        }
        for condition in [
            "input.missing = 1",
            "output.id = 'a'",
            "left.id = 'a'",
            "amount = 1",
            "error.message",
            "input.amount + 1",
        ] {
            let error = refused(&format!(
                "ON CODEC ERROR DROP ON ANY ERROR WHERE {condition} DROP"
            ));
            let RegistryError::InvalidErrorArm {
                route, arm, part, ..
            } = error.current_context()
            else {
                panic!("expected a typed arm refusal for {condition}: {error:?}");
            };
            assert_eq!(route.as_str(), "totals");
            assert_eq!(*arm, ErrorArmPosition::of_index(1), "{condition}");
            assert_eq!(part.to_string(), "WHERE", "{condition}");
        }
    }

    #[test]
    fn every_record_an_arm_sends_is_checked_against_its_own_relay() {
        applied(junction_with(
            "ON ANY ERROR SEND TO stored SET id = input.id, ratio = partial_output.ratio SEND TO \
             audited SET id = error.node LOG RETHROW",
        ))
        .expect("both records are constructed");

        for record in [
            "SET id = input.missing",
            "SET id = input.id, ratio = input.id",
            "SET id = input.id, missing = input.id",
            // An error record is no exception: a sensitive value is never downgraded.
            "SET id = input.secret",
        ] {
            let error = refused(&format!(
                "ON LIMIT ERROR DROP ON ANY ERROR SEND TO stored SET id = input.id SEND TO \
                 audited {record}"
            ));
            let RegistryError::InvalidErrorArm { arm, part, .. } = error.current_context() else {
                panic!("expected a typed arm refusal for {record}: {error:?}");
            };
            assert_eq!(*arm, ErrorArmPosition::of_index(1), "{record}");
            assert_eq!(part.to_string(), "SEND TO 'audited'", "{record}");
        }
    }
}
