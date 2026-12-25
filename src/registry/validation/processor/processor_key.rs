//! Validation of a processor's named key construction before the graph is committed.
//!
//! Layer: decisions.
//! - **Owns.** Resolving and type-checking the key schema and construction of a deduplicator, a
//!   reorderer or one side of a correlator against the record it reads.
//! - **Depends on.** Semantic Models, schema bindings and the shared VM compiler.
//! - **Must not know.** Runtime keyspaces, archive encodings or transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{CreateSchema, DomainName, ModelIndex, ModelName, ProcessorKey};
use nervix_vm::{
    CompileBinding, CompileOptions, KeyInput, OutputMode,
    compile_program_with_options_for_bindings_with_sensitivity, lower_processor_key,
};

use crate::registry::{
    error::{KeyedProcessorKind, RegistryError},
    validation::{
        schema::{
            arrow_schema_for_internal_schema, expect_schema_model,
            readonly_binding_for_internal_schema, schema_sensitivity_for_internal_schema,
        },
        vm::udf_compile_options,
    },
};

#[derive(Debug, thiserror::Error)]
enum MissingKeyDefinition {
    #[error("the key schema has no fields")]
    EmptySchema,
    #[error("the key requires INHERIT or SET")]
    NoConstruction,
}

/// Validates the key `kind`'s processor `identifier` constructs from rows of `input_schema`: its
/// schema exists and declares fields, the construction writes `INHERIT`, `SET` or both, and the
/// construction compiles against the input with the schema's types, nullability and sensitivity.
/// A correlator side's construction reads its record through its own `left` or `right` scope.
pub(super) fn validate_processor_key(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    kind: KeyedProcessorKind,
    key: &ProcessorKey,
    input_schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    let schema = expect_schema_model(domain, identifier, models, &key.schema)?;
    let key_columns = arrow_schema_for_internal_schema(schema);
    let invalid = || RegistryError::ProcessorKey {
        domain: domain.clone(),
        kind,
        node: identifier.clone(),
        schema: key.schema.clone(),
    };
    if schema.fields.is_empty() {
        return Err(Report::new(MissingKeyDefinition::EmptySchema).change_context(invalid()));
    }
    if key.inherit.is_none() && key.assignments.is_empty() {
        return Err(Report::new(MissingKeyDefinition::NoConstruction).change_context(invalid()));
    }
    let key_input = match kind {
        KeyedProcessorKind::Deduplicator | KeyedProcessorKind::Reorderer => KeyInput::Input,
        KeyedProcessorKind::Correlator(side) => KeyInput::Correlator(side),
    };
    let lowered = lower_processor_key(
        key,
        key_input,
        &arrow_schema_for_internal_schema(input_schema),
        &key_columns,
    )
    .change_context_lazy(invalid)?;
    // Inherited fields read `input`; a correlator side's written reads name its own scope, which
    // is the same record.
    let mut bindings = vec![readonly_binding_for_internal_schema("input", input_schema)];
    if let KeyedProcessorKind::Correlator(side) = kind {
        bindings.push(readonly_binding_for_internal_schema(
            side.scope_name(),
            input_schema,
        ));
    }
    bindings.push(CompileBinding::writeonly("output", key_columns.clone()));
    let options = udf_compile_options(
        models,
        CompileOptions {
            output_mode: OutputMode::ExplicitOnly,
            ..CompileOptions::default()
        },
    );
    compile_program_with_options_for_bindings_with_sensitivity(
        &lowered,
        key_columns,
        schema_sensitivity_for_internal_schema(schema),
        bindings,
        options,
    )
    .map(|_| ())
    .change_context_lazy(invalid)
}
