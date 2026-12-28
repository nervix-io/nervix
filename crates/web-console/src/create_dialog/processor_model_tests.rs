//! Complete processor draft and canonical representation checks.
//!
//! Layer: test harness, outside product layer order.
//! - **Owns.** Independent semantic-to-form fixtures and equality oracles for junction,
//!   deduplicator, reorderer, window processor, correlator, reingestor, generator, inferencer and
//!   WASM processor drafts, an inferencer's state-bound inputs and carried state included, and
//!   the generated values a form cannot hold, named before the round trip.
//! - **Depends on.** Current vocabulary generators, visual drafts and canonical Plexus parsing.
//! - **Must not know.** Registry validation or runtime processing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns complete processor draft representation tests")
)]

use std::collections::{BTreeMap, BTreeSet};

use indexmap::IndexMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    Assignment, CorrelationTimeoutAction, CreateCorrelator, CreateGenerator, CreateInferencer,
    CreateStatement, CreateWasmProcessor, CreateWindowProcessor, ErrorArmAction, ErrorArms,
    Expression, FieldName, FlushPolicy, InferencerInputSource, InferencerStateDeclaration,
    InferencerStateInitial, InferencerTensorDeclaration, InferencerTensorDimension,
    InferencerTensorMapping, InferencerTensorSchema, Inheritance, MaterializedStateDependency,
    MaterializedStatePolicy, Model, NodeParametrization, ProcessorInputs, ProcessorOutput,
    ProcessorOutputs, RelayName, RequestedResourceVersion, ResourceName, RouteParametrization,
    Statement, WindowBound, WindowStateLimit, expression_to_plexus,
};
use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};

use super::{
    SelectedReference,
    error_arms_draft::{ErrorActionDraft, ErrorArmDraft, ErrorArmsDraft, ErrorRecordDraft},
    ingestor_route_draft::{
        AssignmentDraft, FlushDraft, IngestRouteDraft, InheritDraft, InheritedFieldDraft,
        InvocationDraft, RouteParametrizationDraft,
    },
    memory_request_field::tests::clauses_filled_for,
    processor_binding_draft::ProcessorBindingDraft,
    processor_correlator_draft::{SideKeyDraft, TimeoutDraft},
    processor_draft::{
        NodeParametrizationDraft, ProcessorDraft, ProcessorFamily, StateDependencyDraft,
        StatePolicyDraft,
    },
    processor_inferencer_draft::{
        DimensionDraft, InputSourceDraft, OrderedDrafts, StateDraft, StateFieldContext,
        StateFieldDraft, StateInitialDraft, TensorDeclarationDraft, TensorMappingDraft,
        TensorShapeDraft,
    },
    processor_input_draft::{InputDraft, InputListDraft},
    processor_window_draft::WindowBoundDraft,
    resource_pin_draft::ResourcePinDraft,
};

fn expression(value: &Expression) -> String {
    expression_to_plexus(value).assured("a current generated expression has canonical Plexus")
}

fn optional_expression(value: &Option<Expression>) -> String {
    match value {
        Some(value) => expression(value),
        None => String::new(),
    }
}

fn assignments(values: &[Assignment]) -> Vec<AssignmentDraft> {
    values
        .iter()
        .map(|value| AssignmentDraft {
            scope: value.target.scope,
            field: Some(SelectedReference::chosen(value.target.field.clone())),
            expression: expression(&value.value),
        })
        .collect()
}

fn inputs(value: &ProcessorInputs) -> Vec<InputDraft> {
    let mut predicates = BTreeMap::<RelayName, String>::new();
    for predicate in &value.r#where {
        predicates.insert(predicate.relay.clone(), expression(&predicate.where_clause));
    }
    let mut drafts = Vec::with_capacity(value.from.len());
    for relay in &value.from {
        let where_clause = match predicates.get(relay) {
            Some(predicate) => predicate.clone(),
            None => String::new(),
        };
        drafts.push(InputDraft {
            relay: Some(SelectedReference::chosen(relay.clone())),
            where_clause,
        });
    }
    drafts
}

/// The input list a draft shows for `value`, its collection included.
fn input_list(value: &ProcessorInputs) -> InputListDraft {
    InputListDraft {
        relays: inputs(value),
        active: 0,
        collect: value.collect_policy.clone(),
    }
}

fn parametrization(value: Option<&NodeParametrization>) -> NodeParametrizationDraft {
    match value {
        None => NodeParametrizationDraft::Unselected,
        Some(NodeParametrization::Unparametrized) => NodeParametrizationDraft::Unparametrized,
        Some(NodeParametrization::ParametrizedBy { parametrizer }) => {
            NodeParametrizationDraft::Parametrized(Some(SelectedReference::chosen(
                parametrizer.clone(),
            )))
        }
    }
}

fn state(values: &[MaterializedStateDependency]) -> Vec<StateDependencyDraft> {
    let mut drafts = Vec::with_capacity(values.len());
    for dependency in values {
        let policy = match &dependency.policy {
            MaterializedStatePolicy::RequiredSkip => StatePolicyDraft::RequiredSkip,
            MaterializedStatePolicy::RequiredWait => StatePolicyDraft::RequiredWait,
            MaterializedStatePolicy::Default(values) => {
                StatePolicyDraft::Default(assignments(values))
            }
        };
        drafts.push(StateDependencyDraft {
            relay: Some(SelectedReference::chosen(dependency.relay.clone())),
            policy,
        });
    }
    drafts
}

fn inheritance(value: Option<&Inheritance>) -> InheritDraft {
    match value {
        None => InheritDraft::None,
        Some(Inheritance::All) => InheritDraft::All,
        Some(Inheritance::AllExcept(fields)) => InheritDraft::AllExcept(
            fields
                .iter()
                .cloned()
                .map(SelectedReference::chosen)
                .collect(),
        ),
        Some(Inheritance::Fields(fields)) => InheritDraft::Fields(
            fields
                .iter()
                .map(|field| InheritedFieldDraft {
                    field: SelectedReference::chosen(field.field.clone()),
                    leak_sensitive: field.leak_sensitive,
                })
                .collect(),
        ),
    }
}

fn route_parametrization(value: Option<&RouteParametrization>) -> RouteParametrizationDraft {
    match value {
        None => RouteParametrizationDraft::Unselected,
        Some(RouteParametrization::Unparametrized) => RouteParametrizationDraft::Unparametrized,
        Some(RouteParametrization::ParametrizedBy {
            parametrizer,
            assignments: values,
        }) => RouteParametrizationDraft::Parametrized {
            parametrizer: Some(SelectedReference::chosen(parametrizer.clone())),
            assignments: assignments(values),
        },
    }
}

fn flush(value: Option<&FlushPolicy>) -> FlushDraft {
    match value {
        None => FlushDraft::Unselected,
        Some(FlushPolicy::Immediate) => FlushDraft::Immediate,
        Some(FlushPolicy::Each {
            interval,
            max_batch_size,
        }) => FlushDraft::Each {
            interval: interval.clone(),
            max_batch_size: max_batch_size.clone(),
        },
    }
}

/// The arms a form holds for `value`, each as its controls show it.
pub(super) fn error_arms(value: &ErrorArms) -> ErrorArmsDraft {
    let mut arms = Vec::with_capacity(value.len());
    for arm in value.iter() {
        let mut actions = Vec::new();
        for action in arm.actions() {
            actions.push(match action {
                ErrorArmAction::SendTo {
                    relay,
                    assignments: values,
                } => ErrorActionDraft::SendTo(ErrorRecordDraft {
                    relay: Some(SelectedReference::chosen(relay.clone())),
                    assignments: assignments(values),
                }),
                ErrorArmAction::Log => ErrorActionDraft::Log,
                ErrorArmAction::Drop => ErrorActionDraft::Drop,
            });
        }
        arms.push(ErrorArmDraft {
            class: Some(arm.class),
            where_clause: optional_expression(&arm.where_clause),
            actions,
            active_action: 0,
            rethrow: arm.body.rethrows(),
        });
    }
    ErrorArmsDraft {
        arms,
        active_arm: 0,
    }
}

fn route(value: &ProcessorOutput) -> IngestRouteDraft {
    let construction = &value.construction;
    let invocations = construction
        .invocations
        .iter()
        .map(|call| InvocationDraft {
            function: call.function.to_string(),
            arguments: call.arguments.iter().map(expression).collect(),
        })
        .collect();
    IngestRouteDraft {
        relay: Some(SelectedReference::chosen(value.relay.clone())),
        inherit: inheritance(construction.inherit.as_ref()),
        assignments: assignments(&construction.assignments),
        where_clause: optional_expression(&construction.where_clause),
        invocations,
        parametrization: route_parametrization(value.parametrization.as_ref()),
        flush: flush(value.flush_policy.as_ref()),
        error_arms: error_arms(&value.error_arms),
    }
}

/// The parts every processor family shares, borrowed from one complete Model.
struct SharedParts<'a> {
    name: String,
    from: &'a ProcessorInputs,
    output_routes: &'a ProcessorOutputs,
    error_arms: &'a ErrorArms,
    parametrized_by: Option<&'a NodeParametrization>,
    mode: nervix_models::AckMode,
    filter_where: &'a Option<Expression>,
    materialized_state: &'a [MaterializedStateDependency],
}

/// The named key and holding time of a keyed processor Model.
struct KeyedParts<'a> {
    key: &'a nervix_models::ProcessorKey,
    max_time: &'a str,
}

fn shared_draft(family: ProcessorFamily, parts: SharedParts<'_>) -> ProcessorDraft {
    let mut draft = ProcessorDraft::new(family);
    draft.name = parts.name;
    draft.mode = parts.mode;
    draft.from = input_list(parts.from);
    draft.filter = optional_expression(parts.filter_where);
    draft.parametrization = parametrization(parts.parametrized_by);
    draft.state = state(parts.materialized_state);
    draft.routes = parts.output_routes.routes.iter().map(route).collect();
    draft.node_error_arms = error_arms(parts.error_arms);
    draft
}

fn keyed_draft(
    family: ProcessorFamily,
    parts: SharedParts<'_>,
    keys: KeyedParts<'_>,
) -> ProcessorDraft {
    let mut draft = shared_draft(family, parts);
    let keyed = draft
        .keyed_mut()
        .assured("a deduplicator or reorderer draft holds its named key");
    let key = keys.key;
    keyed.schema = Some(SelectedReference::chosen(key.schema.clone()));
    if let Some(inherit) = &key.inherit {
        let fragment = nervix_models::ProcessorKey {
            schema: key.schema.clone(),
            inherit: Some(inherit.clone()),
            assignments: Vec::new(),
        }
        .to_canonical_plexus()
        .assured("the inherited fields render");
        let schema = nervix_models::NamePosition::Bare.spell(key.schema.as_str());
        keyed.inherit = fragment
            .strip_prefix(&format!("SCHEMA {schema} INHERIT "))
            .assured("the fragment is a schema and its inheritance clause")
            .into();
    }
    keyed.expressions = key
        .assignments
        .iter()
        .map(|assignment| format!("{} = {}", assignment.target, expression(&assignment.value)))
        .collect();
    keyed.max_time = keys.max_time.to_string();
    draft
}

/// A window bound as its form shows it: each kind it measures as text, and an empty text for a
/// kind it does not.
fn window_bound(value: &WindowBound) -> WindowBoundDraft {
    let messages = match value.messages {
        Some(messages) => messages.to_string(),
        None => String::new(),
    };
    let duration = match &value.duration {
        Some(duration) => duration.clone(),
        None => String::new(),
    };
    WindowBoundDraft { messages, duration }
}

fn window_draft(value: &CreateWindowProcessor) -> ProcessorDraft {
    let mut draft = shared_draft(
        ProcessorFamily::Window,
        SharedParts {
            name: value.name.to_string(),
            from: &value.from,
            output_routes: &value.output_routes,
            error_arms: &value.error_arms,
            parametrized_by: Some(&value.parametrized_by),
            mode: value.mode,
            filter_where: &value.filter_where,
            materialized_state: &value.materialized_state,
        },
    );
    let window = draft
        .window_mut()
        .assured("a window processor draft holds its cadence");
    window.width = window_bound(&value.width);
    window.step = window_bound(&value.step);
    window.state_size = match value.state_limit {
        WindowStateLimit::Unbounded => None,
        WindowStateLimit::MaxBytes(bytes) => Some(format!("{bytes}B")),
    };
    draft
}

/// The inherited fields of a key, as its form's `INHERIT` text shows them.
fn inherited_fields(
    schema: &nervix_models::SchemaName,
    inherit: &nervix_models::Inheritance,
) -> String {
    let fragment = nervix_models::ProcessorKey {
        schema: schema.clone(),
        inherit: Some(inherit.clone()),
        assignments: Vec::new(),
    }
    .to_canonical_plexus()
    .assured("the inherited fields render");
    let schema = nervix_models::NamePosition::Bare.spell(schema.as_str());
    fragment
        .strip_prefix(&format!("SCHEMA {schema} INHERIT "))
        .assured("the fragment is a schema and its inheritance clause")
        .into()
}

/// One key assignment, as its form shows it.
fn assignment(assignment: &nervix_models::Assignment) -> String {
    format!("{} = {}", assignment.target, expression(&assignment.value))
}

/// One side's key construction, as its form shows it.
fn side_key(
    schema: &nervix_models::SchemaName,
    construction: &nervix_models::KeyConstruction,
) -> SideKeyDraft {
    let inherit = match &construction.inherit {
        Some(inherit) => inherited_fields(schema, inherit),
        None => String::new(),
    };
    let assignments = construction
        .assignments
        .iter()
        .map(assignment)
        .collect::<Vec<_>>()
        .join(", ");
    SideKeyDraft {
        inherit,
        assignments,
    }
}

fn timeout(value: &CorrelationTimeoutAction) -> TimeoutDraft {
    match value {
        CorrelationTimeoutAction::Drop => TimeoutDraft::Drop,
        CorrelationTimeoutAction::SendTo { relay } => {
            TimeoutDraft::SendTo(Some(SelectedReference::chosen(relay.clone())))
        }
    }
}

fn correlator_draft(value: &CreateCorrelator) -> ProcessorDraft {
    let mut draft = shared_draft(
        ProcessorFamily::Correlator,
        SharedParts {
            name: value.name.to_string(),
            from: &value.left,
            output_routes: &value.output_routes,
            error_arms: &value.error_arms,
            parametrized_by: Some(&value.parametrized_by),
            mode: value.mode,
            filter_where: &value.filter_where,
            materialized_state: &value.materialized_state,
        },
    );
    let correlator = draft
        .correlator_mut()
        .assured("a correlator draft holds its correlation");
    correlator.right = input_list(&value.right);
    let key = &value.correlate_by;
    correlator.key_schema = Some(SelectedReference::chosen(key.schema.clone()));
    correlator.left_key = side_key(&key.schema, &key.left);
    correlator.right_key = side_key(&key.schema, &key.right);
    correlator.match_policy = Some(value.match_policy);
    correlator.max_time = value.max_time.clone();
    correlator.left_timeout = timeout(&value.timeout_policy.left);
    correlator.right_timeout = timeout(&value.timeout_policy.right);
    draft
}

fn generator_draft(value: &CreateGenerator) -> ProcessorDraft {
    let mut draft = ProcessorDraft::new(ProcessorFamily::Generator);
    draft.name = value.name.to_string();
    draft.parametrization = parametrization(Some(&value.parametrized_by));
    draft.routes = value.output_routes.routes.iter().map(route).collect();
    let generator = draft
        .generator_mut()
        .assured("a generator draft holds its source");
    generator.relay = Some(SelectedReference::chosen(value.materialized_relay.clone()));
    generator.each = value.each.to_string();
    draft
}

/// A resource binding as its form shows it: the chosen resource and requested version, and the
/// file exactly as written.
fn binding(
    resource: &ResourceName,
    version: RequestedResourceVersion,
    file: &str,
) -> ProcessorBindingDraft {
    ProcessorBindingDraft {
        pin: ResourcePinDraft {
            resource: Some(SelectedReference::chosen(resource.clone())),
            version: Some(SelectedReference::chosen(version)),
        },
        file: file.to_string(),
    }
}

/// A tensor shape as its form shows it: each fixed size as its decimal text.
fn shape(value: &InferencerTensorSchema) -> TensorShapeDraft {
    let mut dimensions = Vec::with_capacity(value.dimensions.len());
    for dimension in &value.dimensions {
        dimensions.push(match dimension {
            InferencerTensorDimension::Fixed(size) => DimensionDraft::Size(size.to_string()),
            InferencerTensorDimension::Dynamic => DimensionDraft::Dynamic,
            InferencerTensorDimension::Batch => DimensionDraft::Batch,
        });
    }
    TensorShapeDraft {
        representation: value.representation,
        element_type: value.element_type,
        dimensions,
    }
}

fn ordered<T>(items: Vec<T>) -> OrderedDrafts<T> {
    OrderedDrafts { items, active: 0 }
}

/// A mapping as its form shows it. One that reads a state field declares no shape of its own: the
/// form writes the tensor the carried state declares for that field, as the binding does here.
fn tensor_mapping(value: &InferencerTensorMapping) -> TensorMappingDraft {
    let source = match &value.source {
        InferencerInputSource::Expression(filled) => InputSourceDraft::Expression {
            shape: shape(&value.schema),
            expression: expression(filled),
        },
        InferencerInputSource::State(field) => {
            InputSourceDraft::State(Some(SelectedReference::chosen(field.clone())))
        }
    };
    TensorMappingDraft {
        tensor: value.tensor.clone(),
        source,
    }
}

fn state_initial(value: &InferencerStateInitial) -> StateInitialDraft {
    match value {
        InferencerStateInitial::Zeros => StateInitialDraft::Zeros,
        InferencerStateInitial::Constant(constant) => {
            StateInitialDraft::Constant(expression(constant))
        }
    }
}

/// The carried state as its form lists it: each field in `INITIALIZE` order with its first value,
/// its `SAVE` output port and its tensor. The Model alone carries no schema, so a field is carried
/// as the tensor its `SAVE` output declares.
fn state_draft(value: &InferencerStateDeclaration) -> StateDraft {
    let mut fields = IndexMap::with_capacity(value.initialize.len());
    for entry in &value.initialize {
        fields.insert(
            entry.field.clone(),
            StateFieldDraft {
                context: StateFieldContext::Current,
                shape: TensorShapeDraft::default(),
                initial: state_initial(&entry.value),
                save: String::new(),
            },
        );
    }
    for entry in &value.save {
        let listed = fields
            .entry(entry.field.clone())
            .or_insert_with(|| StateFieldDraft {
                context: StateFieldContext::Current,
                shape: TensorShapeDraft::default(),
                initial: StateInitialDraft::Unselected,
                save: String::new(),
            });
        listed.save = entry.output.tensor.clone();
        listed.shape = shape(&entry.output.schema);
    }
    StateDraft {
        schema: Some(SelectedReference::chosen(value.schema.clone())),
        fields,
        active: 0,
    }
}

fn tensor_declaration(value: &InferencerTensorDeclaration) -> TensorDeclarationDraft {
    TensorDeclarationDraft {
        tensor: value.tensor.clone(),
        shape: shape(&value.schema),
    }
}

fn inferencer_draft(value: &CreateInferencer<RequestedResourceVersion>) -> ProcessorDraft {
    let mut draft = shared_draft(
        ProcessorFamily::Inferencer,
        SharedParts {
            name: value.name.to_string(),
            from: &value.from,
            output_routes: &value.output_routes,
            error_arms: &value.error_arms,
            parametrized_by: Some(&value.parametrized_by),
            mode: value.mode,
            filter_where: &value.filter_where,
            materialized_state: &value.materialized_state,
        },
    );
    let inferencer = draft
        .inferencer_mut()
        .assured("an inferencer draft holds its model");
    inferencer.binding = binding(&value.resource, value.resource_version, &value.file);
    inferencer.working_memory = Some(value.working_memory);
    inferencer.inputs = ordered(value.inputs.iter().map(tensor_mapping).collect());
    inferencer.state = value.state.as_ref().map(state_draft);
    inferencer.outputs = ordered(value.output_schema.iter().map(tensor_declaration).collect());
    draft
}

fn wasm_draft(value: &CreateWasmProcessor<RequestedResourceVersion>) -> ProcessorDraft {
    let mut draft = shared_draft(
        ProcessorFamily::Wasm,
        SharedParts {
            name: value.name.to_string(),
            from: &value.from,
            output_routes: &value.output_routes,
            error_arms: &value.error_arms,
            parametrized_by: Some(&value.parametrized_by),
            mode: value.mode,
            filter_where: &value.filter_where,
            materialized_state: &value.materialized_state,
        },
    );
    let wasm = draft
        .wasm_mut()
        .assured("a WASM processor draft holds its guest");
    wasm.binding = binding(&value.resource, value.resource_version, &value.file);
    wasm.max_fuel = value.limits.max_fuel.to_string();
    wasm.max_memory = format!("{}B", value.limits.max_memory_bytes);
    wasm.max_table_elements = value.limits.max_table_elements.to_string();
    wasm.rejected_state = value.rejected_state_policy;
    draft
}

fn filled(value: &Model<RequestedResourceVersion>) -> ProcessorDraft {
    match value {
        Model::Junction(value) => shared_draft(
            ProcessorFamily::Junction,
            SharedParts {
                name: value.name.to_string(),
                from: &value.from,
                output_routes: &value.output_routes,
                error_arms: &value.error_arms,
                parametrized_by: Some(&value.parametrized_by),
                mode: value.mode,
                filter_where: &value.filter_where,
                materialized_state: &value.materialized_state,
            },
        ),
        Model::Deduplicator(value) => keyed_draft(
            ProcessorFamily::Deduplicator,
            SharedParts {
                name: value.name.to_string(),
                from: &value.from,
                output_routes: &value.output_routes,
                error_arms: &value.error_arms,
                parametrized_by: Some(&value.parametrized_by),
                mode: value.mode,
                filter_where: &value.filter_where,
                materialized_state: &value.materialized_state,
            },
            KeyedParts {
                key: &value.deduplicate_on,
                max_time: &value.max_time,
            },
        ),
        Model::Reorderer(value) => keyed_draft(
            ProcessorFamily::Reorderer,
            SharedParts {
                name: value.name.to_string(),
                from: &value.from,
                output_routes: &value.output_routes,
                error_arms: &value.error_arms,
                parametrized_by: Some(&value.parametrized_by),
                mode: value.mode,
                filter_where: &value.filter_where,
                materialized_state: &value.materialized_state,
            },
            KeyedParts {
                key: &value.order_by,
                max_time: &value.max_time,
            },
        ),
        Model::WindowProcessor(value) => window_draft(value),
        Model::Correlator(value) => correlator_draft(value),
        Model::Generator(value) => generator_draft(value),
        Model::Inferencer(value) => inferencer_draft(value),
        Model::WasmProcessor(value) => wasm_draft(value),
        Model::Reingestor(value) => shared_draft(
            ProcessorFamily::Reingestor,
            SharedParts {
                name: value.name.to_string(),
                from: &value.from,
                output_routes: &value.output_routes,
                error_arms: &value.error_arms,
                parametrized_by: None,
                mode: value.mode,
                filter_where: &value.filter_where,
                materialized_state: &value.materialized_state,
            },
        ),
        other => panic!("{:?} has no processor form", other.kind()),
    }
}

/// Fills a draft and the dialog's shared fields from `value`, builds it back, and requires the
/// complete Model and its canonical statement to survive unchanged.
fn round_trip(value: Model<RequestedResourceVersion>, conditional: bool) {
    let mut draft = filled(&value);
    draft.if_not_exists = conditional;
    let mut actual = draft
        .build()
        .assured("every complete current processor is representable by its visual form");
    clauses_filled_for(&value).write_into(&mut actual);
    assert_eq!(actual, value);
    let statement = Statement::Create(CreateStatement::new(Box::new(actual), conditional));
    let source = statement
        .to_canonical_plexus()
        .assured("every visual processor renders canonical Plexus");
    assert_eq!(
        parse_client_statement(&source)
            .assured("canonical processors reparse without losing a clause"),
        ClientStatement::Server(statement),
        "{source}"
    );
}

#[test]
fn bolero_processor_drafts_preserve_every_complete_model() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
            let junction = Model::Junction(arbitrary.create_junction());
            round_trip(junction, arbitrary.entropy().flag());
            let deduplicator = Model::Deduplicator(arbitrary.create_deduplicator());
            round_trip(deduplicator, arbitrary.entropy().flag());
            let reorderer = Model::Reorderer(arbitrary.create_reorderer());
            round_trip(reorderer, arbitrary.entropy().flag());
            let window = Model::WindowProcessor(arbitrary.create_window_processor());
            round_trip(window, arbitrary.entropy().flag());
            let correlator = Model::Correlator(arbitrary.create_correlator());
            round_trip(correlator, arbitrary.entropy().flag());
            let reingestor = Model::Reingestor(arbitrary.create_reingestor());
            round_trip(reingestor, arbitrary.entropy().flag());
            let generator = Model::Generator(arbitrary.create_generator());
            round_trip(generator, arbitrary.entropy().flag());
            let mut inferencer = arbitrary.create_inferencer();
            name_blank_texts_of_inferencer(&mut inferencer);
            name_repeated_state_fields(&mut inferencer);
            round_trip(Model::Inferencer(inferencer), arbitrary.entropy().flag());
            let mut wasm = arbitrary.create_wasm_processor();
            name(&mut wasm.file);
            round_trip(Model::WasmProcessor(wasm), arbitrary.entropy().flag());
        });
}

/// A carried state whose bindings interleave with an expression input, and whose fields mix a
/// nested array starting from zeros and a scalar starting from a constant, comes back with every
/// `INPUTS`, `INITIALIZE` and `SAVE` entry in its written order. The generated property above
/// reaches carried state only when its input outlasts the tensors drawn before the state, so this
/// round trip covers it on every run.
#[test]
fn a_carried_state_survives_the_round_trip_in_written_order() {
    let source = "CREATE INFERENCER running FROM features USING RESOURCE inference VERSION LATEST \
                  FILE 'models/paired_running_sum.onnx' WORKING MEMORY RETAINED INPUTS { \
                  'carry-count' DENSE TENSOR<F32>[] = state.count, 'features' DENSE \
                  TENSOR<F32>[2] = input.vector, 'carry_total' DENSE TENSOR<F32>[2, 3] = \
                  state.total } STATE SCHEMA paired_state INITIALIZE { total = ZEROS, count = \
                  CAST::<F32>(1) } SAVE { total = 'next_total' DENSE TENSOR<F32>[2, 3], count = \
                  'next-count' DENSE TENSOR<F32>[] } OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] \
                  } UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;";
    let ClientStatement::Server(Statement::Create(create)) =
        parse_client_statement(source).assured("the stateful inferencer is valid Plexus")
    else {
        panic!("CREATE INFERENCER is a server statement that creates a Model");
    };
    let model = *create.body;
    assert!(
        matches!(&model, Model::Inferencer(inferencer) if inferencer.state.is_some()),
        "the inferencer carries state"
    );
    round_trip(model, create.if_not_exists);
}

/// A deduplicator's and a reorderer's key that inherits fields and then sets fields, one of them
/// overwriting an inherited field through `output.`, comes back with its inheritance and every
/// assignment in written order. The generated property above reaches a key's inheritance only when
/// its input outlasts the processors drawn before the key, so this round trip covers it on every
/// run.
#[test]
fn a_key_that_inherits_and_sets_fields_survives_the_round_trip_in_written_order() {
    for source in [
        "CREATE DEDUPLICATOR unique_events FROM incoming DEDUPLICATE ON SCHEMA seen_key INHERIT \
         tenant, priority SET sequence = input.sequence, priority = -output.priority MAX TIME 1m \
         UNPARAMETRIZED TO unique INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        "CREATE REORDERER held_events FROM incoming BY SCHEMA event_order INHERIT tenant, \
         priority SET sequence = input.sequence, priority = -output.priority MAX TIME 10s \
         UNPARAMETRIZED TO ordered INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
    ] {
        let ClientStatement::Server(Statement::Create(create)) =
            parse_client_statement(source).assured("the keyed processor is valid Plexus")
        else {
            panic!("CREATE of a keyed processor is a server statement that creates a Model");
        };
        let model = *create.body;
        let key = match &model {
            Model::Deduplicator(deduplicator) => &deduplicator.deduplicate_on,
            Model::Reorderer(reorderer) => &reorderer.order_by,
            other => panic!("{:?} is not a keyed processor", other.kind()),
        };
        assert!(
            key.inherit.is_some() && key.assignments.len() == 2,
            "the key inherits fields and sets two: {key:?}"
        );
        round_trip(model, create.if_not_exists);
    }
}

/// A declaration that repeats a state field, which no schema can declare, is renamed at the place
/// of the repeat in `INITIALIZE`, `SAVE` and the `INPUTS` binding alike, as the generated property
/// renames it, and then survives the round trip.
#[test]
fn a_repeated_state_field_is_renamed_at_each_place_before_the_round_trip() {
    let source = "CREATE INFERENCER running FROM features USING RESOURCE inference VERSION 1 FILE \
                  'models/running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'first' DENSE \
                  TENSOR<F32>[2] = state.total, 'second' DENSE TENSOR<F32>[] = state.total } \
                  STATE SCHEMA running_state INITIALIZE { total = ZEROS, total = ZEROS } SAVE { \
                  total = 'next' DENSE TENSOR<F32>[2], total = 'last' DENSE TENSOR<F32>[] } \
                  OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } UNPARAMETRIZED TO scored SET \
                  score = score FLUSH IMMEDIATE;";
    let ClientStatement::Server(Statement::Create(create)) =
        parse_client_statement(source).assured("the repeated field still parses")
    else {
        panic!("CREATE INFERENCER is a server statement that creates a Model");
    };
    let Model::Inferencer(mut inferencer) = *create.body else {
        panic!("CREATE INFERENCER creates an inferencer");
    };
    name_repeated_state_fields(&mut inferencer);
    let state = inferencer
        .state
        .as_ref()
        .assured("the inferencer carries state");
    let initialized = state
        .initialize
        .iter()
        .map(|entry| entry.field.as_str())
        .collect::<Vec<_>>();
    let saved = state
        .save
        .iter()
        .map(|entry| entry.field.as_str())
        .collect::<Vec<_>>();
    let mut read = Vec::new();
    for mapping in &inferencer.inputs {
        if let Some(field) = mapping.state_field() {
            read.push(field.as_str());
        }
    }
    assert_eq!(initialized, ["total", "repeated_1"]);
    assert_eq!(saved, ["total", "repeated_1"]);
    assert_eq!(read, ["total", "repeated_1"]);
    round_trip(Model::Inferencer(inferencer), create.if_not_exists);
}

/// Gives a blank text a name. The form reads a blank file, tensor or port name as the choice it
/// still lacks, so a generated blank one is named before the round trip; every other text keeps
/// its exact spelling, surrounding whitespace included.
fn name(text: &mut String) {
    if text.trim().is_empty() {
        text.push_str("named");
    }
}

fn name_blank_texts_of_inferencer(value: &mut CreateInferencer<RequestedResourceVersion>) {
    name(&mut value.file);
    for mapping in &mut value.inputs {
        name(&mut mapping.tensor);
    }
    if let Some(state) = &mut value.state {
        for entry in &mut state.save {
            name(&mut entry.output.tensor);
        }
    }
    for declaration in &mut value.output_schema {
        name(&mut declaration.tensor);
    }
}

/// Gives each repeated state field a name of its own. A schema declares each field once, so the
/// form lists a field of the state schema at most once. The generator draws each field's name on
/// its own and writes the field's `INITIALIZE` entry, its `SAVE` entry and the `INPUTS` mapping
/// that reads it at the same place of each list, so a repeat is renamed at that place of all
/// three before the round trip; every other name keeps its exact spelling.
fn name_repeated_state_fields(value: &mut CreateInferencer<RequestedResourceVersion>) {
    let Some(state) = &mut value.state else {
        return;
    };
    let mut taken = BTreeSet::new();
    for entry in &state.initialize {
        taken.insert(entry.field.clone());
    }
    let mut seen = BTreeSet::new();
    let mut names = Vec::with_capacity(state.initialize.len());
    for entry in &state.initialize {
        if seen.insert(entry.field.clone()) {
            names.push(entry.field.clone());
        } else {
            names.push(unused_field_name(&mut taken));
        }
    }
    for (entry, field) in state.initialize.iter_mut().zip(&names) {
        entry.field = field.clone();
    }
    for (entry, field) in state.save.iter_mut().zip(&names) {
        entry.field = field.clone();
    }
    let mut bindings = Vec::with_capacity(names.len());
    for mapping in &mut value.inputs {
        if let InferencerInputSource::State(field) = &mut mapping.source {
            bindings.push(field);
        }
    }
    for (binding, field) in bindings.into_iter().zip(&names) {
        *binding = field.clone();
    }
}

/// A field name no field of the declaration has, which `taken` holds from then on.
fn unused_field_name(taken: &mut BTreeSet<FieldName>) -> FieldName {
    let mut number = 1_usize;
    loop {
        let candidate = FieldName::parse(&format!("repeated_{number}"))
            .assured("a short lower-case word with a number is a valid field name");
        if taken.insert(candidate.clone()) {
            return candidate;
        }
        number = number
            .checked_add(1)
            .assured("a declaration holds far fewer fields than usize counts");
    }
}
