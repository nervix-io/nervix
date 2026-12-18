//! Validation of a deduplicator's named key construction before the graph is committed.
//!
//! Layer: decisions.
//! - **Owns.** Resolving and type-checking a deduplicator's key schema and construction.
//! - **Depends on.** Semantic Models, schema bindings and the shared VM compiler.
//! - **Must not know.** Runtime keyspaces, archive encodings or transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{CreateDeduplicator, CreateSchema, DomainName, ModelIndex, ModelName};
use nervix_vm::{
    CompileBinding, CompileOptions, KeyInput, OutputMode,
    compile_program_with_options_for_bindings_with_sensitivity, lower_processor_key,
};

use crate::registry::{
    error::RegistryError,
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

pub(super) fn validate_deduplicator_key(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    deduplicator: &CreateDeduplicator,
    input_schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    let key = &deduplicator.deduplicate_on;
    let schema = expect_schema_model(domain, identifier, models, &key.schema)?;
    let key_columns = arrow_schema_for_internal_schema(schema);
    let invalid = || RegistryError::DeduplicatorKey {
        domain: domain.clone(),
        node: identifier.clone(),
        schema: key.schema.clone(),
    };
    if schema.fields.is_empty() {
        return Err(Report::new(MissingKeyDefinition::EmptySchema).change_context(invalid()));
    }
    if key.inherit.is_none() && key.assignments.is_empty() {
        return Err(Report::new(MissingKeyDefinition::NoConstruction).change_context(invalid()));
    }
    let lowered = lower_processor_key(
        key,
        KeyInput::Input,
        &arrow_schema_for_internal_schema(input_schema),
        &key_columns,
    )
    .change_context_lazy(invalid)?;
    let bindings = [
        readonly_binding_for_internal_schema("input", input_schema),
        CompileBinding::writeonly("output", key_columns.clone()),
    ];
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
