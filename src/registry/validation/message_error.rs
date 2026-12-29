//! Which error arm handles a failed operation's structured error, and where the arm sends it.
//!
//! Layer: decisions.
//!
//! - **Owns.** Validating every error arm a model declares: that an error can reach it, the scopes
//!   its condition and records read, the relays it sends to, the parametrization such a relay must
//!   carry, and the schema an error record is constructed against.
//! - **Depends on.** The schema rules.
//! - **Must not know.** How an error is handled or a record is emitted at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::fmt;

use ahash::HashSet;
use error_stack::{Report, ResultExt as _};
use nervix_models::{
    Assignment, CreateSchema, DomainName, ErrorArmAction, ErrorArmPosition, ErrorArms, Expression,
    FieldName, FieldScope, HttpResponseOutcome, IngestorMetadataDeclaration, MessageErrorClass,
    Model, ModelIndex, ModelKind, ModelName, NodeParametrization, ParametrizerName,
    ProcessorOutputs, RelayName, RouteConstruction, SchemaName, StructuredMessageError,
};
use nervix_primitives::sync::StdArc;
use nervix_vm::{
    CompileBinding, CompileOptions, OutputMode, SchemaSensitivity, SemanticScopePolicy,
    compile_program_with_options_for_bindings_with_sensitivity, lower_declared_route_construction,
    program::{Program, SpannedNode},
};
use thiserror::Error;

use crate::registry::{
    error::{ErrorArmList, ErrorArmPart, RegistryError},
    message_error_plan::lower_error_condition,
    validation::{
        materialized_state::referenced_materialized_stream_bindings,
        parametrization::relay_parametrizer,
        processor::processor_first_input_relay,
        schema::{
            all_optional_binding_for_internal_schema, arrow_schema_for_internal_schema,
            expect_schema_model, readonly_binding_for_internal_schema,
            schema_sensitivity_for_internal_schema,
        },
        vm::udf_compile_options,
        wire::{ingestor_input_schema, schema_for_ack_model, schema_for_codec_model},
    },
};

#[derive(Clone, Copy, Default)]
struct MessageErrorSchemas<'a> {
    input: Option<&'a CreateSchema>,
    left: Option<&'a CreateSchema>,
    right: Option<&'a CreateSchema>,
    partial_output: Option<&'a CreateSchema>,
    allow_header_reads: bool,
    /// Whether `left` and `right` are read with every field optional, as a correlator's own arms
    /// read them.
    sides_optional: bool,
    /// The metadata an ingestor's transport declares, which the ingestor's arms read as
    /// `metadata`.
    ingest_metadata: Option<IngestorMetadataDeclaration>,
}

#[derive(Clone, Copy)]
struct MessageErrorValidationSite<'a> {
    domain: &'a DomainName,
    identifier: &'a ModelName,
    node_kind: ModelKind,
}

/// Which list of a node a list of arms is: one route's, or the node's own.
#[derive(Clone, Copy)]
enum ArmsOwner<'a> {
    Route(&'a RelayName),
    Node,
}

impl ArmsOwner<'_> {
    fn list(self) -> ErrorArmList {
        match self {
            Self::Route(relay) => ErrorArmList::Route(relay.clone()),
            Self::Node => ErrorArmList::Node,
        }
    }
}

/// One arm of a node's list, as a diagnostic names it.
#[derive(Clone, Copy)]
struct ErrorArmSite<'a> {
    node: MessageErrorValidationSite<'a>,
    owner: ArmsOwner<'a>,
    arm: ErrorArmPosition,
}

impl ErrorArmSite<'_> {
    /// The refusal of `part` of this arm, whose reason is the report beneath it.
    fn refusal(self, part: ErrorArmPart) -> RegistryError {
        RegistryError::InvalidErrorArm {
            domain: self.node.domain.clone(),
            node_kind: self.node.node_kind,
            node: self.node.identifier.clone(),
            list: self.owner.list(),
            arm: self.arm,
            part,
        }
    }
}

/// The required fields of an error relay's schema that the `SET` of a `SEND TO` leaves unset, in
/// the order the schema declares them. A record of that schema cannot be built without them.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("SET leaves required {} of schema '{schema}' unset", QuotedFields(.fields))]
struct UnsetErrorRecordFields {
    schema: SchemaName,
    fields: Vec<FieldName>,
}

impl UnsetErrorRecordFields {
    /// What `assignments` leave unset of a record of `schema`, or none when they set every required
    /// field. They leave none either when they write a field the schema does not declare: the VM
    /// refuses that one by its name, which says more than the field a misspelled one leaves unset.
    fn of(schema: &CreateSchema, assignments: &[Assignment]) -> Option<Self> {
        let declared = schema
            .fields
            .iter()
            .map(|field| &field.name)
            .collect::<HashSet<_>>();
        let set = assignments
            .iter()
            .map(|assignment| &assignment.target.field)
            .collect::<HashSet<_>>();
        if !set.is_subset(&declared) {
            return None;
        }
        let mut fields = Vec::new();
        for field in &schema.fields {
            if !field.optional && !set.contains(&field.name) {
                fields.push(field.name.clone());
            }
        }
        if fields.is_empty() {
            return None;
        }
        Some(Self {
            schema: schema.name.clone(),
            fields,
        })
    }
}

/// Fields as a refusal names them after the word `required`: "field 'id'", or "fields 'id',
/// 'reason'".
struct QuotedFields<'a>(&'a [FieldName]);

impl fmt::Display for QuotedFields<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let noun = if self.0.len() == 1 { "field" } else { "fields" };
        formatter.write_str(noun)?;
        for (index, field) in self.0.iter().enumerate() {
            let separator = if index == 0 { " " } else { ", " };
            write!(formatter, "{separator}'{field}'")?;
        }
        Ok(())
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
    let arms = ModelArmsValidation { site, models };
    match model {
        Model::Ingestor(node) => {
            let input = ingestor_input_schema(domain, identifier, models, &node.input)?;
            let schemas = MessageErrorSchemas {
                input: Some(input),
                allow_header_reads: node.input.reads_headers(),
                ingest_metadata: Some(
                    nervix_models::IngestorEntityCapabilities::of(node.input.entity_kind())
                        .metadata,
                ),
                ..MessageErrorSchemas::default()
            };
            let rowless = ingestor_rowless_classes(&node.input);
            arms.node(&node.error_arms, &rowless, schemas, None)?;
            if !node.input.rate_limits().has_skip() {
                for (position, arm) in node.error_arms.numbered() {
                    if arm.class
                        == nervix_models::ErrorClassSelector::Class(MessageErrorClass::THROTTLED)
                    {
                        return Err(Report::new(RegistryError::ThrottledErrorArmRequiresSkip {
                            domain: domain.clone(),
                            node: identifier.clone(),
                            list: ErrorArmList::Node,
                            arm: position,
                        }));
                    }
                }
            }
            arms.outputs(&node.output_routes, schemas, None)
        }
        Model::Reingestor(node) => {
            let (input, parametrizer) = arms.first_input(&node.from, "reingestor error input")?;
            let schemas = MessageErrorSchemas {
                input: Some(input),
                ..MessageErrorSchemas::default()
            };
            arms.node(&node.error_arms, &[], schemas, parametrizer)?;
            arms.outputs(&node.output_routes, schemas, parametrizer)
        }
        Model::Generator(node) => arms.outputs(
            &node.output_routes,
            MessageErrorSchemas::default(),
            node.parametrized_by.parametrizer(),
        ),
        Model::Inferencer(node) => {
            let (input, _) = arms.first_input(&node.from, "inferencer error input")?;
            let schemas = MessageErrorSchemas {
                input: Some(input),
                ..MessageErrorSchemas::default()
            };
            let parametrizer = node.parametrized_by.parametrizer();
            arms.node(&node.error_arms, &[], schemas, parametrizer)?;
            arms.outputs(&node.output_routes, schemas, parametrizer)
        }
        Model::WasmProcessor(node) => {
            let (input, _) = arms.first_input(&node.from, "WASM processor error input")?;
            let schemas = MessageErrorSchemas {
                input: Some(input),
                ..MessageErrorSchemas::default()
            };
            let parametrizer = node.parametrized_by.parametrizer();
            arms.node(&node.error_arms, &[], schemas, parametrizer)?;
            arms.outputs(&node.output_routes, schemas, parametrizer)
        }
        Model::Junction(node) => validate_transforming_processor_message_errors(
            site,
            models,
            TransformingProcessorArms {
                inputs: &node.from,
                outputs: &node.output_routes,
                own: &node.error_arms,
                parametrization: &node.parametrized_by,
            },
            "junction error input",
        ),
        Model::Deduplicator(node) => validate_transforming_processor_message_errors(
            site,
            models,
            TransformingProcessorArms {
                inputs: &node.from,
                outputs: &node.output_routes,
                own: &node.error_arms,
                parametrization: &node.parametrized_by,
            },
            "deduplicator error input",
        ),
        Model::Reorderer(node) => validate_transforming_processor_message_errors(
            site,
            models,
            TransformingProcessorArms {
                inputs: &node.from,
                outputs: &node.output_routes,
                own: &node.error_arms,
                parametrization: &node.parametrized_by,
            },
            "reorderer error input",
        ),
        Model::WindowProcessor(node) => arms.window_processor(node),
        Model::Correlator(node) => arms.correlator(node),
        Model::Emitter(node) => arms.emitter(node),
        _ => Ok(()),
    }
}

/// The node whose error arms are validated, and the Models its arms' scopes are resolved from.
#[derive(Clone, Copy)]
struct ModelArmsValidation<'a> {
    site: MessageErrorValidationSite<'a>,
    models: &'a ModelIndex,
}

impl<'a> ModelArmsValidation<'a> {
    /// Validates the arms of each route, which also read the route's partial output.
    fn outputs(
        self,
        outputs: &ProcessorOutputs,
        schemas: MessageErrorSchemas<'_>,
        expected_parametrizer: Option<&ParametrizerName>,
    ) -> Result<(), Report<RegistryError>> {
        let MessageErrorValidationSite {
            domain, identifier, ..
        } = self.site;
        for output in outputs.outputs() {
            let partial_output =
                schema_for_ack_model(domain, identifier, self.models, &output.relay)?;
            validate_error_arms(
                ArmsUnderValidation {
                    site: self.site,
                    owner: ArmsOwner::Route(&output.relay),
                    arms: &output.error_arms,
                    rowless: &[],
                },
                self.models,
                MessageErrorSchemas {
                    partial_output: Some(partial_output),
                    ..schemas
                },
                expected_parametrizer,
            )?;
        }
        Ok(())
    }

    /// Validates the node's own arms, which `rowless` classes of error reach without a row.
    fn node(
        self,
        arms: &ErrorArms,
        rowless: &[MessageErrorClass],
        schemas: MessageErrorSchemas<'_>,
        expected_parametrizer: Option<&ParametrizerName>,
    ) -> Result<(), Report<RegistryError>> {
        validate_error_arms(
            ArmsUnderValidation {
                site: self.site,
                owner: ArmsOwner::Node,
                arms,
                rowless,
            },
            self.models,
            schemas,
            expected_parametrizer,
        )
    }

    /// The schema and parametrizer of the first relay of `inputs`.
    fn first_input(
        self,
        inputs: &nervix_models::ProcessorInputs,
        label: &str,
    ) -> Result<(&'a CreateSchema, Option<&'a ParametrizerName>), Report<RegistryError>> {
        let MessageErrorValidationSite {
            domain, identifier, ..
        } = self.site;
        let relay = processor_first_input_relay(domain, identifier, inputs, label)?;
        let schema = schema_for_ack_model(domain, identifier, self.models, relay)?;
        let parametrizer = relay_parametrizer(domain, identifier, self.models, relay)?;
        Ok((schema, parametrizer))
    }

    fn window_processor(
        self,
        node: &nervix_models::CreateWindowProcessor,
    ) -> Result<(), Report<RegistryError>> {
        let parametrizer = node.parametrized_by.parametrizer();
        // A window's routes build results from the rows it holds and read no input; a row the
        // window refused before admitting it is its own arms' input.
        let (input, _) = self.first_input(&node.from, "window processor error input")?;
        self.node(
            &node.error_arms,
            &[],
            MessageErrorSchemas {
                input: Some(input),
                ..MessageErrorSchemas::default()
            },
            parametrizer,
        )?;
        self.outputs(
            &node.output_routes,
            MessageErrorSchemas::default(),
            parametrizer,
        )
    }

    fn correlator(
        self,
        node: &nervix_models::CreateCorrelator,
    ) -> Result<(), Report<RegistryError>> {
        let (left, _) = self.first_input(&node.left, "correlator left error input")?;
        let (right, _) = self.first_input(&node.right, "correlator right error input")?;
        let schemas = MessageErrorSchemas {
            left: Some(left),
            right: Some(right),
            ..MessageErrorSchemas::default()
        };
        let parametrizer = node.parametrized_by.parametrizer();
        // A record fails before it is paired, on the one side it arrived on.
        self.node(
            &node.error_arms,
            &[],
            MessageErrorSchemas {
                sides_optional: true,
                ..schemas
            },
            parametrizer,
        )?;
        self.outputs(&node.output_routes, schemas, parametrizer)
    }

    /// Validates an emitter's one list once for each relay it reads, each with that relay's schema
    /// and parametrizer.
    fn emitter(self, node: &nervix_models::CreateEmitter) -> Result<(), Report<RegistryError>> {
        let MessageErrorValidationSite {
            domain, identifier, ..
        } = self.site;
        let partial_output = emitter_partial_output_schema(domain, identifier, self.models, node)?;
        for input_relay in node.from.relays() {
            let input = schema_for_ack_model(domain, identifier, self.models, input_relay)?;
            let parametrizer = relay_parametrizer(domain, identifier, self.models, input_relay)?;
            self.node(
                &node.error_arms,
                &[],
                MessageErrorSchemas {
                    input: Some(input),
                    partial_output,
                    ..MessageErrorSchemas::default()
                },
                parametrizer,
            )?;
        }
        Ok(())
    }
}

/// The classes of error an ingestor's own arms can receive with no row: a payload its codec
/// refuses, a payload over the burst of a `RATE LIMIT` clause it writes, one the measure of such
/// a clause fails on, a throttled payload, and a poll's answer its `ON RESPONSE` arms refuse or
/// cannot read. Every other error names the row it failed on.
fn ingestor_rowless_classes(input: &nervix_models::IngestorInput) -> Vec<MessageErrorClass> {
    let mut classes = vec![MessageErrorClass::CODEC];
    if let Some(nervix_models::IngestorEntity::Http(nervix_models::HttpIngestor::Request(polled))) =
        input.transport_entity()
    {
        classes.extend(refused_poll_classes(&polled.responses));
    }
    let clauses = input.rate_limits().clauses();
    let measured = clauses.iter().any(|clause| clause.measure.is_some());
    // A payload costing more than a clause's burst is refused before it becomes rows.
    if !clauses.is_empty() {
        classes.push(MessageErrorClass::LIMIT);
        // Only a SKIP clause consumes excess messages as THROTTLED errors.
        if input.rate_limits().has_skip() {
            classes.push(MessageErrorClass::THROTTLED);
        }
    }
    // So is a payload whose measure fails.
    if measured {
        classes.push(MessageErrorClass::EVALUATION);
    }
    classes
}

/// The classes of error a poll raises for an answer it takes nothing from: those `responses` refuse
/// an answer as, and, where they test bodies, `limit` for one larger than the ingestor reads. One
/// not in the format they read is a `codec` error, as a payload its codec refuses is.
fn refused_poll_classes(responses: &nervix_models::HttpResponseRules) -> Vec<MessageErrorClass> {
    let mut classes = Vec::new();
    if responses.read_bodies() {
        classes.push(MessageErrorClass::LIMIT);
    }
    let outcomes = responses
        .arms
        .iter()
        .map(|arm| arm.outcome)
        .chain(std::iter::once(responses.any));
    for outcome in outcomes {
        match outcome {
            HttpResponseOutcome::Refused => classes.push(MessageErrorClass::REFUSED),
            HttpResponseOutcome::RefusedAsDestinationLimit => {
                classes.push(MessageErrorClass::DESTINATION_LIMIT);
            }
            HttpResponseOutcome::Ok
            | HttpResponseOutcome::Retry
            | HttpResponseOutcome::Misconfigured => {}
        }
    }
    classes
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

/// The lists of arms a transforming processor writes: one per route, and its own.
struct TransformingProcessorArms<'a> {
    inputs: &'a nervix_models::ProcessorInputs,
    outputs: &'a ProcessorOutputs,
    own: &'a ErrorArms,
    parametrization: &'a NodeParametrization,
}

fn validate_transforming_processor_message_errors(
    site: MessageErrorValidationSite<'_>,
    models: &ModelIndex,
    processor: TransformingProcessorArms<'_>,
    input_label: &str,
) -> Result<(), Report<RegistryError>> {
    let MessageErrorValidationSite {
        domain, identifier, ..
    } = site;
    let TransformingProcessorArms {
        inputs,
        outputs,
        own,
        parametrization,
    } = processor;
    let relay = processor_first_input_relay(domain, identifier, inputs, input_label)?;
    let input = schema_for_ack_model(domain, identifier, models, relay)?;
    validate_error_arms(
        ArmsUnderValidation {
            site,
            owner: ArmsOwner::Node,
            arms: own,
            rowless: &[],
        },
        models,
        MessageErrorSchemas {
            input: Some(input),
            ..MessageErrorSchemas::default()
        },
        parametrization.parametrizer(),
    )?;
    for output in outputs.outputs() {
        validate_error_arms(
            ArmsUnderValidation {
                site,
                owner: ArmsOwner::Route(&output.relay),
                arms: &output.error_arms,
                rowless: &[],
            },
            models,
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
            parametrization.parametrizer(),
        )?;
    }
    Ok(())
}

/// One list of arms a node writes, and the classes of error that reach it without a row.
#[derive(Clone, Copy)]
struct ArmsUnderValidation<'a> {
    site: MessageErrorValidationSite<'a>,
    owner: ArmsOwner<'a>,
    arms: &'a ErrorArms,
    rowless: &'a [MessageErrorClass],
}

/// Refuses a list of arms that holds one no error reaches, an arm that reads a row that an error
/// it covers reaches it without, or an arm whose condition or records the graph cannot evaluate.
fn validate_error_arms(
    list: ArmsUnderValidation<'_>,
    models: &ModelIndex,
    schemas: MessageErrorSchemas<'_>,
    expected_parametrizer: Option<&ParametrizerName>,
) -> Result<(), Report<RegistryError>> {
    let ArmsUnderValidation {
        site,
        owner,
        arms,
        rowless,
    } = list;
    if let Some(unreachable) = arms.unreachable_arm() {
        return Err(
            Report::new(unreachable).change_context(RegistryError::UnreachableErrorArm {
                domain: site.domain.clone(),
                node_kind: site.node_kind,
                node: site.identifier.clone(),
                list: owner.list(),
            }),
        );
    }
    for (position, arm) in arms.numbered() {
        if arm.reads_scope(&FieldScope::Input) {
            for class in rowless {
                if arm.class.covers(*class) {
                    return Err(Report::new(RegistryError::ErrorArmReadsAbsentScope {
                        domain: site.domain.clone(),
                        node_kind: site.node_kind,
                        node: site.identifier.clone(),
                        arm: position,
                        scope: "input",
                        class: *class,
                    }));
                }
            }
        }
        let arm_site = ErrorArmSite {
            node: site,
            owner,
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

/// Refuses a `SEND TO` whose relay lacks the expected parametrization, or whose `SET` constructs
/// none: one that leaves a required field unset, or that the arm's scopes cannot run.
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
    let actual_parametrization = relay_parametrizer(domain, identifier, models, relay)?;
    if actual_parametrization != expected_parametrizer {
        let actual_parametrization = match actual_parametrization {
            Some(parametrizer) => NodeParametrization::parametrized_by(parametrizer.clone()),
            None => NodeParametrization::unparametrized(),
        };
        let expected_parametrization = match expected_parametrizer {
            Some(parametrizer) => NodeParametrization::parametrized_by(parametrizer.clone()),
            None => NodeParametrization::unparametrized(),
        };
        return Err(Report::new(
            RegistryError::MessageErrorParametrizationMismatch {
                domain: domain.clone(),
                node_kind,
                node: identifier.clone(),
                list: site.owner.list(),
                error_relay: relay.clone(),
                actual_parametrization,
                expected_parametrization,
            },
        ));
    }

    let refusal = || {
        site.refusal(ErrorArmPart::SendTo {
            relay: relay.clone(),
        })
    };
    let error_output = schema_for_ack_model(domain, identifier, models, relay)?;
    if let Some(unset) = UnsetErrorRecordFields::of(error_output, assignments) {
        return Err(Report::new(unset).change_context(refusal()));
    }
    let output_schema = arrow_schema_for_internal_schema(error_output);
    let lowered = lower_declared_route_construction(
        &RouteConstruction {
            assignments: assignments.to_vec(),
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_write("error_output", "error_output"),
        &output_schema,
    )
    .change_context_lazy(refusal)?;
    compile_error_program(
        site.node,
        models,
        &lowered,
        ErrorProgramOutput::Record {
            schema: error_output,
            arrow: output_schema,
        },
        schemas,
        refusal,
    )
}

/// What a program of an error arm produces.
enum ErrorProgramOutput<'a> {
    /// The record an error relay of this schema takes.
    Record {
        schema: &'a CreateSchema,
        arrow: StdArc<arrow_schema::Schema>,
    },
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
    let (output_schema, output_sensitivity) = match output {
        ErrorProgramOutput::Record { schema, arrow } => {
            (arrow, schema_sensitivity_for_internal_schema(schema))
        }
        ErrorProgramOutput::Condition => (
            StdArc::new(arrow_schema::Schema::empty()),
            SchemaSensitivity::default(),
        ),
    };
    // The output namespace starts without a field. A record's are unset until the assignment that
    // sets each has run, so a required field cannot take one that is not set yet; a condition
    // constructs none.
    let mut bindings = vec![CompileBinding::writable(
        "error_output",
        StdArc::new(arrow_schema::Schema::empty()),
    )];
    if let Some(input) = schemas.input {
        bindings.push(readonly_binding_for_internal_schema("input", input));
    }
    for (side, schema) in [("left", schemas.left), ("right", schemas.right)] {
        let Some(schema) = schema else {
            continue;
        };
        if schemas.sides_optional {
            bindings.push(all_optional_binding_for_internal_schema(side, schema));
        } else {
            bindings.push(readonly_binding_for_internal_schema(side, schema));
        }
    }
    if let Some(metadata) = schemas.ingest_metadata
        && let Some(metadata_schema) = metadata.arrow_schema()
    {
        bindings.push(CompileBinding::readonly(
            "metadata",
            StdArc::new(metadata_schema),
        ));
    }
    if let Some(partial_output) = schemas.partial_output {
        bindings.push(all_optional_binding_for_internal_schema(
            "partial_output",
            partial_output,
        ));
    }
    bindings.push(
        CompileBinding::readonly("error", StructuredMessageError::scope_arrow_schema())
            .with_sensitivity(SchemaSensitivity::from_sensitive_fields(
                StructuredMessageError::SCOPE_SENSITIVE_FIELDS,
            )),
    );
    let local_namespaces = HashSet::from_iter([
        "error_output".to_string(),
        "input".to_string(),
        "left".to_string(),
        "right".to_string(),
        "partial_output".to_string(),
        "error".to_string(),
        "metadata".to_string(),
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

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {

    use nervix_models::{
        AlterRelay, AlterRelayOperation, AlterSchema, AlterSchemaOperation, ParseAsType,
        SchemaField,
    };
    use nervix_vm::{CompileError, CompileErrorCode};

    use super::*;
    use crate::registry::{
        mutation::RegistryMutation,
        test_fixtures::{
            branch_schema, error_arms, explicitly_unparametrized_relay, named, parametrizer,
            relay_parametrized_by, schema, unparametrized_correlator,
        },
        view::Registry,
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

        Registry::new()
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                models_with_arms("coalesce(partial_output.value, 'missing')"),
            )
            .expect("structured correlator error construction should validate");

        let error = Registry::new()
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                models_with_arms("input.value"),
            )
            .expect_err("correlator error construction must not expose input");
        assert!(format!("{error:?}").contains("input"));
    }

    /// A poll takes in nothing of an answer its arms refuse or cannot read, so the error has no row:
    /// an arm of the ingestor's own that can receive it cannot read `input`. Which classes those are
    /// follows from what the arms refuse an answer as and whether they read bodies.
    #[test]
    fn an_arm_a_refused_poll_reaches_cannot_read_a_row() {
        let rowless = |arms: &str| {
            let Model::Ingestor(ingestor) = parsed(&format!(
                "CREATE HTTP REQUEST INGESTOR poll FROM api METHOD 'GET' {arms} EVERY 1s MODE NO \
                 ACK ON QUIESCE SUSPEND DECODE USING codec TO events UNPARAMETRIZED FLUSH \
                 IMMEDIATE;"
            )) else {
                panic!("the statement creates an ingestor");
            };
            ingestor_rowless_classes(&ingestor.input)
        };
        assert_eq!(
            rowless("ON RESPONSE 2xx OK ON RESPONSE ANY RETRY"),
            [MessageErrorClass::CODEC]
        );
        assert_eq!(
            rowless("ON RESPONSE 404 REFUSED ON RESPONSE ANY OK"),
            [MessageErrorClass::CODEC, MessageErrorClass::REFUSED]
        );
        assert_eq!(
            rowless("ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED AS DESTINATION LIMIT"),
            [
                MessageErrorClass::CODEC,
                MessageErrorClass::DESTINATION_LIMIT
            ]
        );
        assert_eq!(
            rowless(
                "RESPONSE FORMAT JSON ON RESPONSE 200 WHERE JAQ '.busy' RETRY ON RESPONSE ANY OK"
            ),
            [MessageErrorClass::CODEC, MessageErrorClass::LIMIT]
        );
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
                     amount = input.amount, cents = {cents};"
                )),
            ]
        };
        let domain = DomainName::parse("default").expect("valid domain");

        Registry::new()
            .apply_batch(&domain, models_reading("partial_output.cents"))
            .expect("a client consumer error route reads the record its route built");

        let error = Registry::new()
            .apply_batch(&domain, models_reading("partial_output.amount"))
            .expect_err("partial_output holds only the fields of the output schema");
        assert!(format!("{error:?}").contains("partial_output"));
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
        let error = Registry::new()
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                vec![
                    schema("event_schema"),
                    schema("error_schema"),
                    branch_schema("branch_key", &["tenant"]),
                    parametrizer("event_branch", "branch_key"),
                    parametrizer("error_branch", "branch_key"),
                    relay_parametrized_by("left_events", "event_schema", "event_branch"),
                    relay_parametrized_by("right_events", "event_schema", "event_branch"),
                    relay_parametrized_by("matched_events", "event_schema", "event_branch"),
                    relay_parametrized_by("correlator_errors", "error_schema", "error_branch"),
                    Model::Correlator(correlator),
                ],
            )
            .expect_err("structurally equal but differently named parametrizers must be rejected");

        let RegistryError::MessageErrorParametrizationMismatch {
            domain,
            node_kind,
            node,
            list,
            error_relay,
            actual_parametrization,
            expected_parametrization,
        } = error.current_context()
        else {
            panic!("expected a typed message error parametrization mismatch: {error:?}");
        };
        assert_eq!(domain.as_str(), "default");
        assert_eq!(*node_kind, ModelKind::Correlator);
        assert_eq!(node.as_str(), "match_events");
        assert_eq!(list, &ErrorArmList::Route(named("matched_events")));
        assert_eq!(error_relay.as_str(), "correlator_errors");
        assert_eq!(
            actual_parametrization,
            &NodeParametrization::parametrized_by(named("error_branch"))
        );
        assert_eq!(
            expected_parametrization,
            &NodeParametrization::parametrized_by(named("event_branch"))
        );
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
        let applied = Registry::new()
            .apply_batch(&DomainName::parse("default").expect("valid domain"), models);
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
                list,
                ..
            } = error.current_context()
            else {
                panic!("expected a typed unreachable arm: {error:?}");
            };
            assert_eq!(*node_kind, ModelKind::Junction);
            assert_eq!(node.as_str(), "handling");
            assert_eq!(list, &ErrorArmList::Route(named("totals")));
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
                list, arm, part, ..
            } = error.current_context()
            else {
                panic!("expected a typed arm refusal for {condition}: {error:?}");
            };
            assert_eq!(list, &ErrorArmList::Route(named("totals")));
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

    /// A node that writes error arms: the route its list stands on, or none for the node's own
    /// list, and the statement that writes `{arms}` there.
    struct ArmOwner {
        kind: ModelKind,
        route: Option<&'static str>,
        statement: &'static str,
    }

    impl ArmOwner {
        /// The list a refusal names.
        fn list(&self) -> ErrorArmList {
            match self.route {
                Some(route) => ErrorArmList::Route(named(route)),
                None => ErrorArmList::Node,
            }
        }
    }

    const JUNCTION: ArmOwner = ArmOwner {
        kind: ModelKind::Junction,
        route: Some("totals"),
        statement: "CREATE JUNCTION handling FROM readings UNPARAMETRIZED TO totals INHERIT id, \
                    amount FLUSH IMMEDIATE {arms};",
    };

    /// One list of every kind whose arms are validated: a route's of every kind with routes, and
    /// the node's own of every kind that writes one.
    const ARM_OWNERS: [ArmOwner; 20] = [
        ArmOwner {
            kind: ModelKind::Ingestor,
            route: None,
            statement: "CREATE CLIENT PRODUCER INGESTOR handling FROM SCHEMA reading MODE ACK \
                        PARALLEL MAX 8 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 2s ON \
                        QUIESCE SUSPEND TIMESTAMP NOW {arms} TO totals INHERIT id, amount \
                        UNPARAMETRIZED FLUSH IMMEDIATE;",
        },
        ArmOwner {
            kind: ModelKind::Reingestor,
            route: None,
            statement: "CREATE REINGESTOR handling FROM readings {arms} TO totals INHERIT id, \
                        amount UNPARAMETRIZED FLUSH IMMEDIATE;",
        },
        ArmOwner {
            kind: ModelKind::Junction,
            route: None,
            statement: "CREATE JUNCTION handling FROM readings UNPARAMETRIZED {arms} TO totals \
                        INHERIT id, amount FLUSH IMMEDIATE;",
        },
        ArmOwner {
            kind: ModelKind::Deduplicator,
            route: None,
            statement: "CREATE DEDUPLICATOR handling FROM readings DEDUPLICATE ON SCHEMA reading \
                        INHERIT ALL MAX TIME 10m UNPARAMETRIZED {arms} TO totals INHERIT id, \
                        amount FLUSH IMMEDIATE;",
        },
        ArmOwner {
            kind: ModelKind::Reorderer,
            route: None,
            statement: "CREATE REORDERER handling FROM readings BY SCHEMA reading INHERIT ALL MAX \
                        TIME 10s UNPARAMETRIZED {arms} TO totals INHERIT id, amount FLUSH \
                        IMMEDIATE;",
        },
        ArmOwner {
            kind: ModelKind::WindowProcessor,
            route: None,
            statement: "CREATE WINDOW PROCESSOR handling FROM readings WIDTH 1 MESSAGES STEP 1 \
                        MESSAGES UNPARAMETRIZED {arms} TO totals SET id = FIRST(input.id), amount \
                        = FIRST(input.amount);",
        },
        ArmOwner {
            kind: ModelKind::Correlator,
            route: None,
            statement: "CREATE CORRELATOR handling LEFT FROM readings RIGHT FROM references \
                        CORRELATE BY SCHEMA reading_key LEFT INHERIT id RIGHT INHERIT id MATCH \
                        EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED \
                        {arms} TO totals SET id = left.id, amount = right.amount FLUSH IMMEDIATE;",
        },
        ArmOwner {
            kind: ModelKind::Inferencer,
            route: None,
            statement: "CREATE INFERENCER handling FROM readings USING RESOURCE model VERSION 1 \
                        FILE 'model.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
                        TENSOR<F32>[2] = input.vector } OUTPUT SCHEMA { 'score' DENSE \
                        TENSOR<F32>[1] } UNPARAMETRIZED {arms} TO totals SET id = 'scored', \
                        amount = 1 FLUSH IMMEDIATE;",
        },
        ArmOwner {
            kind: ModelKind::WasmProcessor,
            route: None,
            statement: "CREATE WASM PROCESSOR handling FROM readings USING RESOURCE guest VERSION \
                        1 FILE 'guest.wasm' MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE \
                        ELEMENTS 4096 UNPARAMETRIZED {arms} TO totals SET id = id, amount = \
                        amount;",
        },
        ArmOwner {
            kind: ModelKind::Ingestor,
            route: Some("totals"),
            statement: "CREATE CLIENT PRODUCER INGESTOR handling FROM SCHEMA reading MODE ACK \
                        PARALLEL MAX 8 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 2s ON \
                        QUIESCE SUSPEND TIMESTAMP NOW TO totals INHERIT id, amount UNPARAMETRIZED \
                        FLUSH IMMEDIATE {arms};",
        },
        ArmOwner {
            kind: ModelKind::Reingestor,
            route: Some("totals"),
            statement: "CREATE REINGESTOR handling FROM readings TO totals INHERIT id, amount \
                        UNPARAMETRIZED FLUSH IMMEDIATE {arms};",
        },
        JUNCTION,
        ArmOwner {
            kind: ModelKind::Deduplicator,
            route: Some("totals"),
            statement: "CREATE DEDUPLICATOR handling FROM readings DEDUPLICATE ON SCHEMA reading \
                        INHERIT ALL MAX TIME 10m UNPARAMETRIZED TO totals INHERIT id, amount \
                        FLUSH IMMEDIATE {arms};",
        },
        ArmOwner {
            kind: ModelKind::Reorderer,
            route: Some("totals"),
            statement: "CREATE REORDERER handling FROM readings BY SCHEMA reading INHERIT ALL MAX \
                        TIME 10s UNPARAMETRIZED TO totals INHERIT id, amount FLUSH IMMEDIATE \
                        {arms};",
        },
        ArmOwner {
            kind: ModelKind::WindowProcessor,
            route: Some("totals"),
            statement: "CREATE WINDOW PROCESSOR handling FROM readings WIDTH 1 MESSAGES STEP 1 \
                        MESSAGES UNPARAMETRIZED TO totals SET id = FIRST(input.id), amount = \
                        FIRST(input.amount) {arms};",
        },
        ArmOwner {
            kind: ModelKind::Correlator,
            route: Some("totals"),
            statement: "CREATE CORRELATOR handling LEFT FROM readings RIGHT FROM references \
                        CORRELATE BY SCHEMA reading_key LEFT INHERIT id RIGHT INHERIT id MATCH \
                        EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO \
                        totals SET id = left.id, amount = right.amount FLUSH IMMEDIATE {arms};",
        },
        ArmOwner {
            kind: ModelKind::Inferencer,
            route: Some("totals"),
            statement: "CREATE INFERENCER handling FROM readings USING RESOURCE model VERSION 1 \
                        FILE 'model.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
                        TENSOR<F32>[2] = input.vector } OUTPUT SCHEMA { 'score' DENSE \
                        TENSOR<F32>[1] } UNPARAMETRIZED TO totals SET id = 'scored', amount = 1 \
                        FLUSH IMMEDIATE {arms};",
        },
        ArmOwner {
            kind: ModelKind::WasmProcessor,
            route: Some("totals"),
            statement: "CREATE WASM PROCESSOR handling FROM readings USING RESOURCE guest VERSION \
                        1 FILE 'guest.wasm' MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE \
                        ELEMENTS 4096 UNPARAMETRIZED TO totals SET id = id, amount = amount \
                        {arms};",
        },
        ArmOwner {
            kind: ModelKind::Generator,
            route: Some("totals"),
            statement: "CREATE GENERATOR handling USING MATERIALIZED STATE readings EACH 100ms \
                        UNPARAMETRIZED TO totals SET id = relay_state.readings.id, amount = \
                        relay_state.readings.amount FLUSH IMMEDIATE {arms};",
        },
        ArmOwner {
            kind: ModelKind::Emitter,
            route: None,
            statement: "CREATE CLIENT CONSUMER EMITTER handling FROM readings TO SCHEMA total \
                        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s \
                        INHERIT id, amount BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE \
                        {arms};",
        },
    ];

    /// The graph of `owner`, writing `arms`, whose error relay `stored` requires three fields and
    /// leaves one optional.
    fn owner_with(owner: &ArmOwner, arms: &str) -> Vec<Model> {
        vec![
            parsed("CREATE SCHEMA reading (id STRING, amount I64, vector ARRAY<F32, 2>);"),
            parsed("CREATE SCHEMA reading_key (id STRING);"),
            parsed("CREATE SCHEMA total (id STRING, amount I64);"),
            parsed(
                "CREATE SCHEMA failure (id STRING, reason STRING, note STRING OPTIONAL, attempts \
                 I64);",
            ),
            parsed(
                "CREATE SCHEMA audited_failure (id STRING, reason STRING, note STRING OPTIONAL, \
                 attempts I64, auditor STRING);",
            ),
            parsed(
                "CREATE RELAY readings SCHEMA reading UNPARAMETRIZED WITH MATERIALIZED STATE LAST \
                 BY TIMESTAMP;",
            ),
            parsed("CREATE RELAY references SCHEMA reading UNPARAMETRIZED;"),
            parsed("CREATE RELAY totals SCHEMA total UNPARAMETRIZED;"),
            parsed("CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;"),
            parsed(&owner.statement.replace("{arms}", arms)),
        ]
    }

    /// A graph of one client producer ingestor that writes `rate_limit` and `arms` of its own,
    /// with an error relay `raw` whose `body` field is sensitive as `sensitive` says.
    fn ingestor_with(rate_limit: &str, arms: &str, sensitive: bool) -> Vec<Model> {
        let body = if sensitive {
            "BYTES OPTIONAL SENSITIVE"
        } else {
            "BYTES OPTIONAL"
        };
        vec![
            parsed("CREATE SCHEMA reading (id STRING, amount I64);"),
            parsed(&format!(
                "CREATE SCHEMA raw_failure (id STRING OPTIONAL, class STRING, body {body});"
            )),
            parsed("CREATE RELAY totals SCHEMA reading UNPARAMETRIZED;"),
            parsed("CREATE RELAY raw SCHEMA raw_failure UNPARAMETRIZED;"),
            parsed(&format!(
                "CREATE CLIENT PRODUCER INGESTOR handling FROM SCHEMA reading MODE ACK PARALLEL \
                 MAX 8 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 2s {rate_limit} ON QUIESCE \
                 SUSPEND TIMESTAMP NOW {arms} TO totals INHERIT ALL UNPARAMETRIZED FLUSH \
                 IMMEDIATE;"
            )),
        ]
    }

    #[test]
    fn an_ingestor_arm_reads_input_only_where_every_error_it_covers_has_a_row() {
        applied(ingestor_with(
            "",
            "ON VALIDATION ERROR SEND TO raw SET id = input.id, class = error.class",
            false,
        ))
        .expect("a validation error of an ingestor names the row it failed on");
        applied(ingestor_with(
            "",
            "ON LIMIT ERROR SEND TO raw SET id = input.id, class = error.class",
            false,
        ))
        .expect("without a RATE LIMIT every limit error of an ingestor names its row");

        let error = applied(ingestor_with(
            "RATE LIMIT 2 OF payload.rows PER 1s BURST 4 SKIP",
            "ON LIMIT ERROR SEND TO raw SET id = input.id, class = error.class",
            false,
        ))
        .expect_err("a payload over the burst has no row");
        let RegistryError::ErrorArmReadsAbsentScope {
            node_kind,
            node,
            arm,
            scope,
            class,
            ..
        } = error.current_context()
        else {
            panic!("expected a typed absent scope: {error:?}");
        };
        assert_eq!(*node_kind, ModelKind::Ingestor);
        assert_eq!(node.as_str(), "handling");
        assert_eq!(*arm, ErrorArmPosition::of_index(0));
        assert_eq!(*scope, "input");
        assert_eq!(*class, MessageErrorClass::LIMIT);

        let throttled_without_limit = applied(ingestor_with("", "ON THROTTLED ERROR DROP", false))
            .expect_err("ON THROTTLED ERROR requires a SKIP clause");
        assert!(
            matches!(
                throttled_without_limit.current_context(),
                RegistryError::ThrottledErrorArmRequiresSkip { .. }
            ),
            "{throttled_without_limit:?}"
        );
        applied(ingestor_with(
            "RATE LIMIT 2 OF payload.rows PER 1s BURST 4 SKIP",
            "ON THROTTLED ERROR DROP",
            false,
        ))
        .expect("ON THROTTLED ERROR is accepted when a SKIP clause is written");

        let kafka_pause_only = vec![
            parsed("CREATE SCHEMA event (id I64);"),
            parsed("CREATE WIRE JSON SCHEMA event_wire MODE STRICT (id INTEGER);"),
            parsed(
                "CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;",
            ),
            parsed("CREATE RELAY out SCHEMA event UNPARAMETRIZED;"),
            parsed("CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };"),
            parsed(
                "CREATE KAFKA TOPIC INGESTOR handling FROM broker TOPIC 'events' OFFSET BY DOMAIN \
                 MODE NO ACK RATE LIMIT 2 PER 1s BURST 2 PAUSE ON QUIESCE SUSPEND DECODE USING \
                 event_codec ON THROTTLED ERROR DROP TO out INHERIT ALL UNPARAMETRIZED FLUSH \
                 IMMEDIATE;",
            ),
        ];
        let pause_only_error = Registry::new()
            .apply_batch(
                &DomainName::parse("default").expect("valid domain"),
                kafka_pause_only,
            )
            .expect_err("PAUSE-only ingestor must refuse ON THROTTLED ERROR");
        assert!(
            matches!(
                pause_only_error.current_context(),
                RegistryError::ThrottledErrorArmRequiresSkip { .. }
            ),
            "{pause_only_error:?}"
        );
    }

    #[test]
    fn the_undecodable_payload_is_sensitive_and_stays_so() {
        applied(ingestor_with(
            "",
            "ON CODEC ERROR SEND TO raw SET class = error.class, body = error.payload",
            true,
        ))
        .expect("a sensitive field keeps the payload's bytes");

        let error = applied(ingestor_with(
            "",
            "ON CODEC ERROR SEND TO raw SET class = error.class, body = error.payload",
            false,
        ))
        .expect_err("the payload's bytes are never downgraded to a field that is not sensitive");
        let RegistryError::InvalidErrorArm { list, part, .. } = error.current_context() else {
            panic!("expected a typed arm refusal: {error:?}");
        };
        assert_eq!(list, &ErrorArmList::Node);
        assert_eq!(
            part,
            &ErrorArmPart::SendTo {
                relay: named("raw")
            }
        );
    }

    #[test]
    fn every_list_of_arms_names_each_required_field_a_record_leaves_unset() {
        for owner in &ARM_OWNERS {
            let kind = owner.kind.as_str();
            applied(owner_with(
                owner,
                "ON ANY ERROR SEND TO stored SET attempts = 1, id = error.node, reason = \
                 error.class",
            ))
            .unwrap_or_else(|error| panic!("{kind}: {error:#}"));

            let error = applied(owner_with(
                owner,
                "ON LIMIT ERROR DROP ON ANY ERROR LOG SEND TO stored SET reason = error.class, \
                 note = error.message",
            ))
            .expect_err("a record that leaves required fields unset must be refused");
            let RegistryError::InvalidErrorArm {
                domain,
                node_kind,
                node,
                list,
                arm,
                part,
            } = error.current_context()
            else {
                panic!("{kind}: expected a typed arm refusal: {error:?}");
            };
            assert_eq!(domain.as_str(), "default", "{kind}");
            assert_eq!(*node_kind, owner.kind, "{kind}");
            assert_eq!(node.as_str(), "handling", "{kind}");
            assert_eq!(list, &owner.list(), "{kind}");
            assert_eq!(*arm, ErrorArmPosition::of_index(1), "{kind}");
            assert_eq!(
                part,
                &ErrorArmPart::SendTo {
                    relay: named("stored")
                },
                "{kind}"
            );
            let unset = error
                .downcast_ref::<UnsetErrorRecordFields>()
                .expect("the unset fields are named beneath the refusal");
            assert_eq!(unset.schema.as_str(), "failure", "{kind}");
            assert_eq!(unset.fields, [named("id"), named("attempts")], "{kind}");
            assert_eq!(
                format!("{error:#}"),
                format!(
                    "{kind} 'handling'{list} in domain 'default' has an invalid SEND TO 'stored' \
                     in error arm 2: SET leaves required fields 'id', 'attempts' of schema \
                     'failure' unset"
                ),
                "{kind}"
            );
        }
    }

    #[test]
    fn a_record_field_the_relay_does_not_declare_is_refused_by_its_name() {
        let error = applied(owner_with(
            &JUNCTION,
            "ON ANY ERROR SEND TO stored SET id = error.node, raeson = error.class, attempts = 1",
        ))
        .expect_err("the relay's schema declares no such field");
        let RegistryError::InvalidErrorArm { part, .. } = error.current_context() else {
            panic!("expected a typed arm refusal: {error:?}");
        };
        assert_eq!(part.to_string(), "SEND TO 'stored'");
        let refusal = error
            .downcast_ref::<CompileError>()
            .expect("the VM's refusal is beneath the arm's");
        assert_eq!(refusal.code, CompileErrorCode::UnknownSet);
        assert!(refusal.message.contains("'raeson'"), "{refusal}");
    }

    #[test]
    fn an_assignment_reads_a_record_field_only_once_it_is_set() {
        for record in [
            "SET id = error.node, reason = id, attempts = 1",
            // An unset field reads as null, which an optional field takes and a function may
            // replace.
            "SET note = reason, id = error.node, reason = error.class, attempts = 1",
            "SET id = coalesce(note, 'unknown'), reason = error.class, attempts = 1",
            "SET id = coalesce(reason, 'unknown'), reason = error.class, attempts = 1",
        ] {
            applied(owner_with(
                &JUNCTION,
                &format!("ON ANY ERROR SEND TO stored {record}"),
            ))
            .unwrap_or_else(|error| panic!("{record}: {error:#}"));
        }

        for record in [
            "SET id = reason, reason = error.class, attempts = 1",
            "SET id = id, reason = error.class, attempts = 1",
            "SET id = note, reason = error.class, attempts = 1",
        ] {
            let error = applied(owner_with(
                &JUNCTION,
                &format!("ON ANY ERROR SEND TO stored {record}"),
            ))
            .expect_err("a required field cannot take the value of an unset one");
            let RegistryError::InvalidErrorArm { part, .. } = error.current_context() else {
                panic!("{record}: expected a typed arm refusal: {error:?}");
            };
            assert_eq!(part.to_string(), "SEND TO 'stored'", "{record}");
            let refusal = error
                .downcast_ref::<CompileError>()
                .expect("the VM's refusal is beneath the arm's");
            assert_eq!(
                refusal.code,
                CompileErrorCode::NullForRequiredField,
                "{record}"
            );
        }
    }

    #[test]
    fn a_change_of_an_error_relay_or_its_schema_is_refused_while_an_arm_leaves_a_field_unset() {
        let domain = DomainName::parse("default").expect("valid domain");
        let registry = Registry::new();
        registry
            .apply_batch(
                &domain,
                owner_with(
                    &JUNCTION,
                    "ON ANY ERROR SEND TO stored SET id = error.node, reason = error.class, \
                     attempts = 1",
                ),
            )
            .expect("the arm sets every required field");

        let alter_failure = |operation: AlterSchemaOperation| {
            RegistryMutation::AlterSchema(AlterSchema {
                schema: named("failure"),
                operations: vec![operation],
            })
        };
        let auditor = |optional: bool| AlterSchemaOperation::AddField {
            field: SchemaField {
                name: named("auditor"),
                ty: ParseAsType::String,
                optional,
                sensitive: false,
            },
        };
        for (change, schema, unset_field) in [
            (alter_failure(auditor(false)), "failure", "auditor"),
            (
                alter_failure(AlterSchemaOperation::SetFieldOptional {
                    field: named("note"),
                    optional: false,
                }),
                "failure",
                "note",
            ),
            (
                RegistryMutation::AlterRelay(AlterRelay {
                    relay: named("stored"),
                    operations: vec![AlterRelayOperation::SetSchema {
                        schema: named("audited_failure"),
                    }],
                }),
                "audited_failure",
                "auditor",
            ),
        ] {
            let error = registry
                .apply_mutation_batch(&domain, vec![change])
                .expect_err("the arm would leave a required field unset");
            let RegistryError::InvalidErrorArm { node, list, .. } = error.current_context() else {
                panic!("expected a typed arm refusal: {error:?}");
            };
            assert_eq!(node.as_str(), "handling");
            assert_eq!(list, &ErrorArmList::Route(named("totals")));
            let unset = error
                .downcast_ref::<UnsetErrorRecordFields>()
                .expect("the unset field is named beneath the refusal");
            assert_eq!(unset.schema.as_str(), schema);
            assert_eq!(unset.fields, [named(unset_field)]);
        }

        registry
            .apply_mutation_batch(&domain, vec![alter_failure(auditor(true))])
            .expect("an optional field may stay unset");
    }
}
