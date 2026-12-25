//! Layer: engines and infrastructure.
//!
//! - **Owns.** Resolving the scopes an update of a state row reads and writes before lowering its
//!   assignments.
//! - **Depends on.** Semantic assignments, the Arrow schema of a row's columns and the expression
//!   frontend.
//! - **Must not know.** Which state a row belongs to, which of its columns are read-only, or how the
//!   new values reach the row.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns frontend scope resolution for updates of state rows"
    )
)]

use arrow_schema::Schema;
use nervix_models::{
    Assignment, AssignmentTargetScope, FieldReference, FieldScope, RouteConstruction,
};

use super::{
    FrontendError, FrontendErrorKind, FrontendResult, SemanticScopePolicy,
    lower_declared_route_construction, operation_span, resolve_expression,
};
use crate::program::{Program, SpannedNode};

/// Lowers the ordered `SET` list of an update of state rows, whose settable columns are the fields
/// of `row_schema`.
///
/// Both the targets and the reads of the row become fields of the `state` namespace, so an
/// assignment reads what an earlier one wrote. A target is a column's name alone. A value names the
/// scope of every field it reads: `state`, and `branch` when the row belongs to a branch.
pub fn lower_state_row_update<'a>(
    assignments: impl IntoIterator<Item = &'a Assignment>,
    row_schema: &Schema,
    parametrized: bool,
) -> FrontendResult<SpannedNode<Program>> {
    let mut resolved = RouteConstruction::default();
    for (index, assignment) in assignments.into_iter().enumerate() {
        let span = operation_span(index);
        let target = &assignment.target;
        if target.scope != AssignmentTargetScope::Bare {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::InvalidStateRowTarget {
                    found: target.scope,
                },
            ));
        }
        if row_schema.field_with_name(target.field.as_str()).is_err() {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::UnknownStateRowTarget {
                    field: target.field.clone(),
                },
            ));
        }
        let value =
            resolve_expression(&assignment.value, &mut |reference| match &reference.scope {
                FieldScope::State => Ok(FieldReference::bare(reference.field.clone())),
                FieldScope::Branch if parametrized => Ok(reference.clone()),
                _ => Err(FrontendError::report(
                    span,
                    FrontendErrorKind::ReadUnavailableInStateRowUpdate {
                        found: reference.clone(),
                        parametrized,
                    },
                )),
            })?;
        resolved.assignments.push(Assignment {
            target: target.clone(),
            value,
        });
    }
    lower_declared_route_construction(
        &resolved,
        SemanticScopePolicy::read_write("state", "state"),
        row_schema,
    )
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the scopes and assignments of an update of state rows"
    )
)]
mod tests {
    use arrow_schema::DataType;
    use nervix_models::FieldName;

    use super::{
        super::tests::{assert_frontend_error, construction, nullable_schema},
        *,
    };
    use crate::{
        cast::ConversionKind,
        program::{BinaryOp, CastFailure, Expr, FieldRef},
    };

    fn record() -> Schema {
        nullable_schema(&[("quota", DataType::Int64), ("label", DataType::Utf8)])
    }

    fn lowered(source: &str, parametrized: bool) -> FrontendResult<SpannedNode<Program>> {
        let route = construction(source);
        lower_state_row_update(&route.assignments, &record(), parametrized)
    }

    fn state(field: &str) -> FieldRef {
        FieldRef {
            relay: "state".to_string(),
            field: field.to_string(),
        }
    }

    #[test]
    fn an_update_reads_and_writes_the_row_in_the_written_order() {
        let program = lowered(
            "SET quota = state.quota * 2, label = CAST(state.quota), label = branch.tenant",
            true,
        )
        .expect("an update of the row's own columns lowers");

        let targets: Vec<&FieldRef> = program.inner.set.iter().map(|(target, _)| target).collect();
        assert_eq!(targets, [&state("quota"), &state("label"), &state("label")]);

        let Expr::Binary { op, left, .. } = &program.inner.set[0].1.inner else {
            panic!("the first value is a product: {:?}", program.inner.set[0].1);
        };
        assert_eq!(*op, BinaryOp::Mul);
        assert_eq!(left.inner, Expr::FieldRef(state("quota")));

        let Expr::Cast {
            expr,
            data_type,
            kind,
            on_failure,
        } = &program.inner.set[1].1.inner
        else {
            panic!("the second value is a cast: {:?}", program.inner.set[1].1);
        };
        assert_eq!(expr.inner, Expr::FieldRef(state("quota")));
        assert_eq!(*data_type, DataType::Utf8);
        assert_eq!(*kind, ConversionKind::Cast);
        assert_eq!(*on_failure, CastFailure::Error);

        assert_eq!(
            program.inner.set[2].1.inner,
            Expr::FieldRef(FieldRef {
                relay: "branch".to_string(),
                field: "tenant".to_string(),
            })
        );
        assert!(program.inner.filter.is_none());
        assert!(program.inner.invoke.is_empty());
    }

    /// A watermark is a column of the row that no `SET` writes, so its name is not in the schema of
    /// the settable columns. Whoever compiles the program knows which columns a value can read.
    #[test]
    fn a_value_reads_a_column_the_update_cannot_write() {
        let program = lowered("SET label = TRY_CAST(state.arrived_at)", true)
            .expect("a read of another column of the row lowers");
        let Expr::Cast { expr, .. } = &program.inner.set[0].1.inner else {
            panic!("the value is a cast: {:?}", program.inner.set[0].1);
        };
        assert_eq!(expr.inner, Expr::FieldRef(state("arrived_at")));
    }

    #[test]
    fn a_target_names_a_column_of_the_row_alone() {
        for (source, scope) in [
            ("SET branch.tenant = 'acme'", AssignmentTargetScope::Branch),
            ("SET output.quota = 1", AssignmentTargetScope::Output),
            ("SET message.quota = 1", AssignmentTargetScope::Message),
        ] {
            assert_frontend_error(
                lowered(source, true),
                FrontendErrorKind::InvalidStateRowTarget { found: scope },
            );
        }
        assert_frontend_error(
            lowered("SET tenant = 'acme'", true),
            FrontendErrorKind::UnknownStateRowTarget {
                field: FieldName::parse("tenant").expect("a field name"),
            },
        );
    }

    #[test]
    fn a_value_reads_the_row_and_its_branch_and_nothing_else() {
        for (read, message) in [
            ("quota", "quota is unavailable in SET of a state row"),
            (
                "partition",
                "partition is unavailable in SET of a state row",
            ),
            ("message.quota", "message.quota is unavailable"),
            ("input.quota", "input.quota is unavailable"),
            ("ordering_key.quota", "ordering_key.quota is unavailable"),
            (
                "relay_state.limits.quota",
                "relay_state.limits.quota is unavailable",
            ),
        ] {
            let error = lowered(&format!("SET quota = 1 + {read}"), true)
                .expect_err("a value reads only the row and its branch");
            let text = error.current_context().kind.to_string();
            assert!(
                text.starts_with(message)
                    && text.ends_with("SET reads state.<field>, branch.<field> and constants"),
                "{read}: {text}"
            );
        }
    }

    #[test]
    fn a_row_without_a_branch_offers_no_branch_field() {
        let error = lowered("SET label = branch.tenant", false)
            .expect_err("an unparametrized row belongs to no branch");
        assert_eq!(
            error.current_context().kind.to_string(),
            "branch.tenant is unavailable in SET of a state row. SET reads state.<field> and \
             constants"
        );
    }

    /// Each refusal names the assignment it is about by its place in the list.
    #[test]
    fn a_refusal_points_at_its_assignment() {
        let error = lowered("SET quota = 1, label = note", true)
            .expect_err("the second assignment reads a bare name");
        assert_eq!(error.current_context().span, operation_span(1));
    }
}
