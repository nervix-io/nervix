//! Layer: engines and infrastructure.
//!
//! - **Owns.** Resolving the scopes of a named processor key before lowering its construction.
//! - **Depends on.** Semantic key declarations, Arrow schemas and the expression frontend.
//! - **Must not know.** Parser state, placement or the keyspace that holds the result.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns frontend scope resolution for processor keys")
)]

use arrow_schema::Schema;
use nervix_models::{AssignmentTargetScope, FieldReference, FieldScope, ProcessorKey};

use super::{
    FrontendError, FrontendErrorKind, FrontendResult, lower_transforming_route, operation_span,
    resolve_expression,
};
use crate::program::{Program, SpannedNode};

/// Lowers a named processor key using original input for bare reads and ordered output fields
/// for explicit `output` reads.
pub fn lower_processor_key(
    key: &ProcessorKey,
    input_schema: &Schema,
    key_schema: &Schema,
) -> FrontendResult<SpannedNode<Program>> {
    let mut construction = key.construction();
    for (index, assignment) in construction.assignments.iter_mut().enumerate() {
        let span = operation_span(index);
        if !matches!(
            assignment.target.scope,
            AssignmentTargetScope::Bare | AssignmentTargetScope::Output
        ) {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::InvalidProcessorKeyTarget {
                    found: assignment.target.scope,
                },
            ));
        }
        assignment.value =
            resolve_expression(&assignment.value, &mut |reference| match &reference.scope {
                FieldScope::Bare => Ok(FieldReference::scoped(
                    FieldScope::Input,
                    reference.field.clone(),
                )),
                FieldScope::Input | FieldScope::Output => Ok(reference.clone()),
                found => Err(FrontendError::report(
                    span,
                    FrontendErrorKind::ScopeUnavailableInProcessorKey {
                        found: found.clone(),
                    },
                )),
            })?;
    }
    lower_transforming_route(&construction, input_schema, key_schema)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the scopes and assignments of a key construction"
    )
)]
mod tests {
    use arrow_schema::DataType;
    use nervix_models::{ConversionFunction, Expression, Inheritance};

    use super::{
        super::tests::{assert_frontend_error, assignment, field, nullable_schema},
        *,
    };
    use crate::{
        cast::ConversionKind,
        program::{CastFailure, Expr},
    };

    #[test]
    fn named_deduplicator_keys_lower_inherited_fields_and_ordered_assignments() {
        let input = nullable_schema(&[("ref", DataType::Int16), ("source", DataType::Int16)]);
        let output = nullable_schema(&[
            ("ref", DataType::Int16),
            ("alias", DataType::Int16),
            ("missing", DataType::Int16),
        ]);
        let mut key = nervix_models::ProcessorKey {
            schema: nervix_models::SchemaName::parse("event_key").expect("schema name"),
            inherit: Some(Inheritance::AllExcept(vec![field("source")])),
            assignments: vec![
                assignment(AssignmentTargetScope::Bare, "alias", "output.ref"),
                assignment(AssignmentTargetScope::Output, "alias", "source"),
            ],
        };
        let program = lower_processor_key(&key, &input, &output).expect("the ordered key lowers");
        let targets = program
            .inner
            .set
            .iter()
            .map(|(target, _)| target.field.as_str())
            .collect::<Vec<_>>();
        assert_eq!(targets, ["ref", "alias", "alias"]);

        key.assignments[0] = assignment(AssignmentTargetScope::Bare, "alias", "branch.ref");
        assert_frontend_error(
            lower_processor_key(&key, &input, &output),
            FrontendErrorKind::ScopeUnavailableInProcessorKey {
                found: FieldScope::Branch,
            },
        );
    }

    #[test]
    fn a_key_conversion_can_use_its_declared_field_type() {
        let input = nullable_schema(&[("value", DataType::Utf8)]);
        let output = nullable_schema(&[("code", DataType::UInt16)]);
        let mut parse = assignment(AssignmentTargetScope::Bare, "code", "value");
        parse.value = Expression::Conversion {
            expression: Box::new(parse.value),
            function: ConversionFunction::TryParse,
            target: None,
        };
        let key = ProcessorKey {
            schema: nervix_models::SchemaName::parse("event_key").expect("schema name"),
            inherit: None,
            assignments: vec![parse],
        };
        let program =
            lower_processor_key(&key, &input, &output).expect("the key conversion lowers");
        assert!(matches!(
            &program.inner.set[0].1.inner,
            Expr::Cast {
                data_type: DataType::UInt16,
                kind: ConversionKind::Parse,
                on_failure: CastFailure::Null,
                ..
            }
        ));
    }
}
