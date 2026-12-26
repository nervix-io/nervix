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
use nervix_models::{
    AssignmentTargetScope, CorrelatorSide, FieldReference, FieldScope, ProcessorKey,
};

use super::{
    FrontendError, FrontendErrorKind, FrontendResult, Span, lower_transforming_route,
    operation_span, resolve_expression,
};
use crate::program::{Program, SpannedNode};

/// The record a processor key is constructed from, and the scope its assignments name that
/// record's fields through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyInput {
    /// A deduplicator's input record, read through bare names and `input.field`.
    Input,
    /// One side of a correlator, read only through its own scope, `left.field` or `right.field`.
    /// The lowered program reads that scope's namespace for written reads and `input` for
    /// inherited fields, and both name the side's record.
    Correlator(CorrelatorSide),
}

impl KeyInput {
    /// The scope a key of this input names its record's fields through.
    pub const fn scope_name(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Correlator(side) => side.scope_name(),
        }
    }

    /// The field `reference` reads, or the error of a scope this key cannot read. `output.field`
    /// reads a key field set earlier, whatever the key's input.
    fn resolve(self, reference: &FieldReference, span: Span) -> FrontendResult<FieldReference> {
        match (self, &reference.scope) {
            (_, FieldScope::Output) | (Self::Input, FieldScope::Input) => Ok(reference.clone()),
            (Self::Input, FieldScope::Bare) => Ok(FieldReference::scoped(
                FieldScope::Input,
                reference.field.clone(),
            )),
            (Self::Correlator(side), scope) if *scope == side.scope() => Ok(reference.clone()),
            (input, found) => Err(FrontendError::report(
                span,
                FrontendErrorKind::ScopeUnavailableInProcessorKey {
                    input,
                    found: found.clone(),
                },
            )),
        }
    }
}

/// The key a scope error names: a processor key, or one side of a correlator's key, which reads
/// only its own record.
impl std::fmt::Display for KeyInput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Input => formatter.write_str("a processor key"),
            Self::Correlator(side) => write!(formatter, "the {side} side of a correlator key"),
        }
    }
}

/// Lowers a named processor key: `input` reads the original record of a deduplicator, a
/// correlator side reads its own record through its own scope, and explicit `output` reads take
/// key fields in the order they were set.
pub fn lower_processor_key(
    key: &ProcessorKey,
    input: KeyInput,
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
        assignment.value = resolve_expression(&assignment.value, &mut |reference| {
            input.resolve(reference, span)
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

    use super::{
        super::tests::{assert_frontend_error, construction, nullable_schema},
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
        let route =
            construction("INHERIT ALL EXCEPT source SET alias = output.ref, output.alias = source");
        let mut key = ProcessorKey {
            schema: nervix_models::SchemaName::parse("event_key").expect("schema name"),
            inherit: route.inherit,
            assignments: route.assignments,
        };
        let program = lower_processor_key(&key, KeyInput::Input, &input, &output)
            .expect("the ordered key lowers");
        let targets = program
            .inner
            .set
            .iter()
            .map(|(target, _)| target.field.as_str())
            .collect::<Vec<_>>();
        assert_eq!(targets, ["ref", "alias", "alias"]);

        key.assignments = construction("SET alias = branch.ref").assignments;
        assert_frontend_error(
            lower_processor_key(&key, KeyInput::Input, &input, &output),
            FrontendErrorKind::ScopeUnavailableInProcessorKey {
                input: KeyInput::Input,
                found: FieldScope::Branch,
            },
        );
    }

    fn side_key(construction_text: &str) -> ProcessorKey {
        let route = construction(construction_text);
        ProcessorKey {
            schema: nervix_models::SchemaName::parse("order_key").expect("schema name"),
            inherit: route.inherit,
            assignments: route.assignments,
        }
    }

    #[test]
    fn a_correlator_side_reads_only_its_own_scope_and_inherits_from_its_record() {
        let right = nullable_schema(&[("tenant", DataType::Utf8), ("order_ref", DataType::Utf8)]);
        let key = nullable_schema(&[("tenant", DataType::Utf8), ("order_id", DataType::Utf8)]);
        let program = lower_processor_key(
            &side_key("INHERIT tenant SET order_id = lower(right.order_ref)"),
            KeyInput::Correlator(CorrelatorSide::Right),
            &right,
            &key,
        )
        .expect("a right side reads its own record");
        let reads = program
            .inner
            .set
            .iter()
            .map(|(target, value)| (target.field.as_str(), value.inner.clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            reads.len(),
            2,
            "the inherited field and the written assignment"
        );
        assert_eq!(reads[0].0, "tenant");
        assert!(
            matches!(&reads[0].1, Expr::FieldRef(field) if field.relay == "input" && field.field == "tenant"),
            "an inherited field reads the side's record: {:?}",
            reads[0].1
        );
        assert_eq!(reads[1].0, "order_id");

        for (text, found) in [
            ("SET order_id = left.order_ref", FieldScope::Left),
            ("SET order_id = order_ref", FieldScope::Bare),
            ("SET order_id = input.order_ref", FieldScope::Input),
            ("SET order_id = branch.tenant", FieldScope::Branch),
        ] {
            assert_frontend_error(
                lower_processor_key(
                    &side_key(text),
                    KeyInput::Correlator(CorrelatorSide::Right),
                    &right,
                    &key,
                ),
                FrontendErrorKind::ScopeUnavailableInProcessorKey {
                    input: KeyInput::Correlator(CorrelatorSide::Right),
                    found,
                },
            );
        }
        lower_processor_key(
            &side_key(
                "SET tenant = right.tenant, order_id = concat(output.tenant, right.order_ref)",
            ),
            KeyInput::Correlator(CorrelatorSide::Right),
            &right,
            &key,
        )
        .expect("a side reads the key fields it set earlier through output");
    }

    #[test]
    fn a_key_conversion_can_use_its_declared_field_type() {
        let input = nullable_schema(&[("value", DataType::Utf8)]);
        let output = nullable_schema(&[("code", DataType::UInt16)]);
        let key = ProcessorKey {
            schema: nervix_models::SchemaName::parse("event_key").expect("schema name"),
            inherit: None,
            assignments: construction("SET code = TRY_PARSE(value)").assignments,
        };
        let program = lower_processor_key(&key, KeyInput::Input, &input, &output)
            .expect("the key conversion lowers");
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
