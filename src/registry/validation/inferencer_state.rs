//! The named-state, fixed tensor and initialization contracts of model-carried inferencer state.
//!
//! Layer: decisions.
//! - **Owns.** The state schema's field types, complete `INITIALIZE` and `SAVE` records, the
//!   `INPUTS` bindings that read a field whole, exact state port tensor types, distinct stateful
//!   model ports and deterministic exact `INITIALIZE` values.
//! - **Depends on.** The vocabulary, the VM type checker and validated UDF declarations.
//! - **Must not know.** ONNX sessions, branch task lifetimes or snapshot and recovery mechanisms.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "validates inferencer state before planning")
)]

use ahash::{HashMap, HashSet};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{
    CreateInferencer, CreateSchema, DomainName, Expression, FieldName, FieldScope,
    InferencerStateDeclaration, InferencerStateInitial, InferencerTensorDimension,
    InferencerTensorSchema, ModelIndex, ModelName, SchemaName,
};
use nervix_primitives::sync::StdArc;
use nervix_vm::{
    CompileBinding, CompileOptions, DeclaredResult, OutputMode, SchemaSensitivity,
    SemanticScopePolicy, compile_program_with_options_for_bindings_with_sensitivity,
    infer_set_expr_types_for_bindings_with_udfs, lower_assignment_value,
    program::{FieldRef, Program},
};

use super::{
    materialized_state::expression_contains_nondeterministic_or_side_effect_call,
    schema::expect_schema_model, vm::udf_compile_options,
};
use crate::registry::error::RegistryError;

/// The individual refusal stays beneath the typed owning inferencer context.
#[derive(Debug, Clone, thiserror::Error)]
pub(in crate::registry) enum InferencerStateValidationError {
    #[error("the model port is declared twice")]
    DuplicatePort,
    #[error("a message tensor fixed axis exceeds Arrow's supported list size")]
    ArrowAxis,
    #[error("INPUTS reads state.{field}, but the inferencer declares no STATE SCHEMA")]
    ReadWithoutState { field: FieldName },
    #[error(
        "INPUTS '{port}' reads state.{field} inside an expression; a model input reads a state \
         field whole, as state.{field}"
    )]
    ReadInsideExpression { port: String, field: FieldName },
    #[error("state field '{field}' cannot be OPTIONAL")]
    OptionalField { field: FieldName },
    #[error("state field '{field}' must be F32 or a fixed-size ARRAY of F32")]
    FieldType { field: FieldName },
    #[error("INITIALIZE does not set state field '{field}'")]
    InitializeMissing { field: FieldName },
    #[error("INITIALIZE sets state field '{field}' more than once")]
    InitializeRepeated { field: FieldName },
    #[error("INITIALIZE sets '{field}', which STATE SCHEMA '{schema}' does not declare")]
    InitializeUnknown {
        field: FieldName,
        schema: SchemaName,
    },
    #[error("SAVE does not set state field '{field}'")]
    SaveMissing { field: FieldName },
    #[error("SAVE sets state field '{field}' more than once")]
    SaveRepeated { field: FieldName },
    #[error("SAVE sets '{field}', which STATE SCHEMA '{schema}' does not declare")]
    SaveUnknown {
        field: FieldName,
        schema: SchemaName,
    },
    #[error("INPUTS reads state.{field}, which STATE SCHEMA '{schema}' does not declare")]
    ReadUnknown {
        field: FieldName,
        schema: SchemaName,
    },
    #[error("no model input reads state field '{field}'")]
    Unread { field: FieldName },
    #[error("more than one model input reads state field '{field}'")]
    ReadRepeated { field: FieldName },
    #[error("INPUTS declares '{port}' as {declared}, but state field '{field}' is {expected}")]
    InputType {
        port: String,
        field: FieldName,
        declared: String,
        expected: String,
    },
    #[error("SAVE declares '{port}' as {declared}, but state field '{field}' is {expected}")]
    SaveType {
        port: String,
        field: FieldName,
        declared: String,
        expected: String,
    },
    #[error("the fixed tensor element count exceeds the supported size")]
    ElementCount,
    #[error("the combined branch state byte count exceeds the supported size")]
    ByteCount,
    #[error("INITIALIZE must be constant and read no fields")]
    FieldRead,
    #[error("INITIALIZE must be deterministic and side-effect-free")]
    Nondeterministic,
    #[error("failed to lower INITIALIZE")]
    LowerInitial,
    #[error("failed to type-check INITIALIZE")]
    CompileInitial,
    #[error("INITIALIZE produced no value")]
    NoInitialValue,
    #[error(
        "INITIALIZE gives state field '{field}' a value of type {actual:?} (nullable: \
         {nullable}); the field is {expected}"
    )]
    InitialType {
        field: FieldName,
        expected: String,
        actual: arrow_schema::DataType,
        nullable: bool,
    },
}

/// Validates the carried state an inferencer declares against its state schema, and refuses a
/// `state.<field>` input of an inferencer that declares none.
pub(in crate::registry) fn ensure_inferencer_state(
    domain: &DomainName,
    node: &ModelName,
    models: &ModelIndex,
    processor: &CreateInferencer,
) -> error_stack::Result<(), RegistryError> {
    let declaration = || RegistryError::InferencerStateDeclaration {
        domain: domain.clone(),
        node: node.clone(),
    };
    ensure_whole_state_reads(processor).change_context(declaration())?;
    let Some(state) = &processor.state else {
        if let Some(field) = processor
            .inputs
            .iter()
            .find_map(nervix_models::InferencerTensorMapping::state_field)
        {
            return Err(
                Report::new(InferencerStateValidationError::ReadWithoutState {
                    field: field.clone(),
                })
                .change_context(declaration()),
            );
        }
        return Ok(());
    };
    let port = |port: &str| RegistryError::InferencerState {
        domain: domain.clone(),
        node: node.clone(),
        port: port.to_owned(),
    };
    let schema = expect_schema_model(domain, node, models, &state.schema)?;
    let fields = state_field_tensors(schema).change_context(declaration())?;
    ensure_complete_records(state, schema, &fields).change_context(declaration())?;
    ensure_state_inputs(processor, state, &fields).change_context(declaration())?;
    ensure_distinct_ports(processor, state, port)?;
    let field_tensor = |field: &FieldName| {
        fields
            .get(field)
            .verified("complete INITIALIZE and SAVE records name only fields of the state schema")
    };
    for save in &state.save {
        let expected = field_tensor(&save.field);
        if save.output.schema != *expected {
            return Err(Report::new(InferencerStateValidationError::SaveType {
                port: save.output.tensor.clone(),
                field: save.field.clone(),
                declared: save.output.schema.to_canonical_plexus(),
                expected: expected.to_canonical_plexus(),
            })
            .change_context(declaration()));
        }
    }
    let mut bytes = 0u64;
    for field in &schema.fields {
        let elements = field_tensor(&field.name)
            .fixed_element_count()
            .ok_or_else(|| {
                Report::new(InferencerStateValidationError::ElementCount)
                    .change_context(declaration())
            })?;
        let elements = u64::try_from(elements)
            .change_context(InferencerStateValidationError::ByteCount)
            .change_context_lazy(declaration)?;
        let tensor_bytes = elements.checked_mul(4).ok_or_else(|| {
            Report::new(InferencerStateValidationError::ByteCount).change_context(declaration())
        })?;
        bytes = bytes.checked_add(tensor_bytes).ok_or_else(|| {
            Report::new(InferencerStateValidationError::ByteCount).change_context(declaration())
        })?;
    }
    for entry in &state.initialize {
        let InferencerStateInitial::Constant(expression) = &entry.value else {
            continue;
        };
        ensure_initial_constant(models, &entry.field, field_tensor(&entry.field), expression)
            .change_context_lazy(declaration)?;
    }
    Ok(())
}

/// Every model port is bound once across `INPUTS`, `SAVE` and `OUTPUT SCHEMA`, and every message
/// and state tensor's fixed axes fit an Arrow list.
fn ensure_distinct_ports(
    processor: &CreateInferencer,
    state: &InferencerStateDeclaration,
    context: impl Fn(&str) -> RegistryError,
) -> error_stack::Result<(), RegistryError> {
    let ports = processor
        .inputs
        .iter()
        .map(|input| (&input.tensor, &input.schema))
        .chain(
            state
                .save
                .iter()
                .map(|save| (&save.output.tensor, &save.output.schema)),
        )
        .chain(
            processor
                .output_schema
                .iter()
                .map(|output| (&output.tensor, &output.schema)),
        );
    let mut seen = HashSet::default();
    for (port, schema) in ports {
        if schema.dimensions.iter().any(|axis| {
            matches!(axis, InferencerTensorDimension::Fixed(size) if i32::try_from(size.get()).is_err())
        }) {
            return Err(Report::new(InferencerStateValidationError::ArrowAxis)
                .change_context(context(port)));
        }
        if !seen.insert(port.as_str()) {
            return Err(Report::new(InferencerStateValidationError::DuplicatePort)
                .change_context(context(port)));
        }
    }
    Ok(())
}

/// The tensor each field of the state schema is carried as. A field must be required and hold a
/// type the state contract carries.
fn state_field_tensors(
    schema: &CreateSchema,
) -> error_stack::Result<HashMap<FieldName, InferencerTensorSchema>, InferencerStateValidationError>
{
    let mut fields = HashMap::default();
    for field in &schema.fields {
        if field.optional {
            return Err(Report::new(InferencerStateValidationError::OptionalField {
                field: field.name.clone(),
            }));
        }
        let tensor = InferencerTensorSchema::of_state_field(&field.ty).ok_or_else(|| {
            Report::new(InferencerStateValidationError::FieldType {
                field: field.name.clone(),
            })
        })?;
        fields.insert(field.name.clone(), tensor);
    }
    Ok(fields)
}

/// `INITIALIZE` and `SAVE` each set every field of the state schema exactly once and no other.
fn ensure_complete_records(
    state: &InferencerStateDeclaration,
    schema: &CreateSchema,
    fields: &HashMap<FieldName, InferencerTensorSchema>,
) -> error_stack::Result<(), InferencerStateValidationError> {
    let mut initialized = HashSet::default();
    for entry in &state.initialize {
        if !fields.contains_key(&entry.field) {
            return Err(Report::new(
                InferencerStateValidationError::InitializeUnknown {
                    field: entry.field.clone(),
                    schema: state.schema.clone(),
                },
            ));
        }
        if !initialized.insert(&entry.field) {
            return Err(Report::new(
                InferencerStateValidationError::InitializeRepeated {
                    field: entry.field.clone(),
                },
            ));
        }
    }
    if let Some(field) = schema
        .fields
        .iter()
        .find(|field| !initialized.contains(&field.name))
    {
        return Err(Report::new(
            InferencerStateValidationError::InitializeMissing {
                field: field.name.clone(),
            },
        ));
    }
    let mut saved = HashSet::default();
    for entry in &state.save {
        if !fields.contains_key(&entry.field) {
            return Err(Report::new(InferencerStateValidationError::SaveUnknown {
                field: entry.field.clone(),
                schema: state.schema.clone(),
            }));
        }
        if !saved.insert(&entry.field) {
            return Err(Report::new(InferencerStateValidationError::SaveRepeated {
                field: entry.field.clone(),
            }));
        }
    }
    if let Some(field) = schema
        .fields
        .iter()
        .find(|field| !saved.contains(&field.name))
    {
        return Err(Report::new(InferencerStateValidationError::SaveMissing {
            field: field.name.clone(),
        }));
    }
    Ok(())
}

/// A model input reads a state field whole, as `state.<field>`: no function, cast or arithmetic
/// reads one inside a larger expression.
fn ensure_whole_state_reads(
    processor: &CreateInferencer,
) -> error_stack::Result<(), InferencerStateValidationError> {
    for input in &processor.inputs {
        let Some(expression) = input.expression() else {
            continue;
        };
        let mut read = None;
        expression.visit_fields(&mut |reference| {
            if read.is_none() && reference.scope == FieldScope::State {
                read = Some(reference.field.clone());
            }
        });
        if let Some(field) = read {
            return Err(Report::new(
                InferencerStateValidationError::ReadInsideExpression {
                    port: input.tensor.clone(),
                    field,
                },
            ));
        }
    }
    Ok(())
}

/// Every field is read whole by exactly one model input, declared at the field's exact tensor type.
fn ensure_state_inputs(
    processor: &CreateInferencer,
    state: &InferencerStateDeclaration,
    fields: &HashMap<FieldName, InferencerTensorSchema>,
) -> error_stack::Result<(), InferencerStateValidationError> {
    let mut read = HashSet::default();
    for input in &processor.inputs {
        let Some(field) = input.state_field() else {
            continue;
        };
        let Some(expected) = fields.get(field) else {
            return Err(Report::new(InferencerStateValidationError::ReadUnknown {
                field: field.clone(),
                schema: state.schema.clone(),
            }));
        };
        if !read.insert(field) {
            return Err(Report::new(InferencerStateValidationError::ReadRepeated {
                field: field.clone(),
            }));
        }
        if input.schema != *expected {
            return Err(Report::new(InferencerStateValidationError::InputType {
                port: input.tensor.clone(),
                field: field.clone(),
                declared: input.schema.to_canonical_plexus(),
                expected: expected.to_canonical_plexus(),
            }));
        }
    }
    for entry in &state.initialize {
        if !read.contains(&entry.field) {
            return Err(Report::new(InferencerStateValidationError::Unread {
                field: entry.field.clone(),
            }));
        }
    }
    Ok(())
}

/// A constant `INITIALIZE` value reads no field, calls only deterministic functions without side
/// effects, and type-checks as exactly the field's non-null type.
fn ensure_initial_constant(
    models: &ModelIndex,
    field: &FieldName,
    tensor: &InferencerTensorSchema,
    expression: &Expression,
) -> error_stack::Result<(), InferencerStateValidationError> {
    let mut field_read = false;
    expression.visit_fields(&mut |_| field_read = true);
    if field_read {
        return Err(Report::new(InferencerStateValidationError::FieldRead));
    }
    if expression_contains_nondeterministic_or_side_effect_call(expression, models) {
        return Err(Report::new(
            InferencerStateValidationError::Nondeterministic,
        ));
    }
    let declared = tensor.message_type().arrow_data_type();
    let value = lower_assignment_value(
        expression,
        SemanticScopePolicy::read_write("input", "initial"),
        DeclaredResult::Type(&declared),
    )
    .change_context(InferencerStateValidationError::LowerInitial)?;
    let parsed = Program::single_assignment(
        FieldRef {
            relay: "initial".to_owned(),
            field: "initial_tensor".to_owned(),
        },
        value,
    );
    let inferred = infer_set_expr_types_for_bindings_with_udfs(
        &parsed,
        [
            CompileBinding::readonly("input", StdArc::new(arrow_schema::Schema::empty())),
            CompileBinding::writeonly("initial", StdArc::new(arrow_schema::Schema::empty())),
        ],
        udf_compile_options(models, CompileOptions::default()).udf_signatures,
    )
    .change_context(InferencerStateValidationError::CompileInitial)?;
    let inferred = inferred
        .first()
        .ok_or_else(|| Report::new(InferencerStateValidationError::NoInitialValue))?;
    if !tensor.matches_initial_type(&inferred.data_type) || inferred.nullable {
        return Err(Report::new(InferencerStateValidationError::InitialType {
            field: field.clone(),
            expected: tensor.message_type().to_canonical_plexus(),
            actual: inferred.data_type.clone(),
            nullable: inferred.nullable,
        }));
    }
    let output_schema = StdArc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "initial_tensor",
        inferred.data_type.clone(),
        false,
    )]));
    compile_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        output_schema.clone(),
        SchemaSensitivity::default(),
        [
            CompileBinding::readonly("input", StdArc::new(arrow_schema::Schema::empty())),
            CompileBinding::writeonly("initial", output_schema),
        ],
        udf_compile_options(
            models,
            CompileOptions {
                output_mode: OutputMode::ExplicitOnly,
                ..CompileOptions::default()
            },
        ),
    )
    .change_context(InferencerStateValidationError::CompileInitial)?;
    Ok(())
}

trait StateInitialType {
    fn matches_initial_type(&self, actual: &arrow_schema::DataType) -> bool;
}

impl StateInitialType for InferencerTensorSchema {
    fn matches_initial_type(&self, actual: &arrow_schema::DataType) -> bool {
        use arrow_schema::DataType;
        let mut actual = actual;
        for axis in &self.dimensions {
            let InferencerTensorDimension::Fixed(size) = axis else {
                return false;
            };
            let DataType::FixedSizeList(field, length) = actual else {
                return false;
            };
            if u32::try_from(*length).ok() != Some(size.get()) || field.is_nullable() {
                return false;
            }
            actual = field.data_type();
        }
        matches!(actual, DataType::Float32)
    }
}

#[cfg(test)]
#[path = "inferencer_state_tests.rs"]
mod tests;
