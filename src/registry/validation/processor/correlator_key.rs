//! Validation of a correlator's named key before the graph is committed.
//!
//! Layer: decisions.
//! - **Owns.** Resolving a correlator's key schema and type-checking the construction each side
//!   writes against that side's own record.
//! - **Depends on.** Semantic Models, schema bindings and the shared VM compiler.
//! - **Must not know.** Runtime matching, the records a branch keeps waiting or transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{
    CorrelatorSide, CreateCorrelator, CreateSchema, DomainName, ModelIndex, ModelName,
};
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
    #[error("the side writes neither INHERIT nor SET")]
    NoConstruction,
}

/// The records of one side of a correlator, as its key construction reads them.
pub(super) struct CorrelatorSideSchemas<'a> {
    pub(super) left: &'a CreateSchema,
    pub(super) right: &'a CreateSchema,
}

impl CorrelatorSideSchemas<'_> {
    fn of(&self, side: CorrelatorSide) -> &CreateSchema {
        match side {
            CorrelatorSide::Left => self.left,
            CorrelatorSide::Right => self.right,
        }
    }
}

/// Checks that the key schema exists and has fields, and that each side constructs a complete key
/// of it from its own record: every required field assigned, with its exact type and sensitivity,
/// through reads of its own scope or of the key fields it set earlier.
pub(super) fn validate_correlation_key(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    correlator: &CreateCorrelator,
    sides: &CorrelatorSideSchemas<'_>,
) -> Result<(), Report<RegistryError>> {
    let key = &correlator.correlate_by;
    let schema = expect_schema_model(domain, identifier, models, &key.schema)?;
    let key_columns = arrow_schema_for_internal_schema(schema);
    for side in CorrelatorSide::BOTH {
        let invalid = || RegistryError::CorrelatorKey {
            domain: domain.clone(),
            node: identifier.clone(),
            schema: key.schema.clone(),
            side,
        };
        if schema.fields.is_empty() {
            return Err(Report::new(MissingKeyDefinition::EmptySchema).change_context(invalid()));
        }
        let construction = key.construction(side);
        if construction.inherit.is_none() && construction.assignments.is_empty() {
            return Err(Report::new(MissingKeyDefinition::NoConstruction).change_context(invalid()));
        }
        let input_schema = sides.of(side);
        let lowered = lower_processor_key(
            &key.side_key(side),
            KeyInput::Correlator(side),
            &arrow_schema_for_internal_schema(input_schema),
            &key_columns,
        )
        .change_context_lazy(invalid)?;
        // Written reads name the side's own scope and inherited fields read `input`; both are the
        // side's record.
        let bindings = [
            readonly_binding_for_internal_schema("input", input_schema),
            readonly_binding_for_internal_schema(side.scope_name(), input_schema),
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
            key_columns.clone(),
            schema_sensitivity_for_internal_schema(schema),
            bindings,
            options,
        )
        .change_context_lazy(invalid)?;
    }
    Ok(())
}
