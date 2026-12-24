//! Layer: engines and infrastructure.
//!
//! - **Owns.** Settling the result type of a conversion or a total from its written type or the
//!   declared assignment it fills, the declared result an assignment supplies to a JSON value read
//!   that writes no type, and lowering the conversion's operation and failure policy.
//! - **Depends on.** Semantic expressions, Arrow schemas, and the VM frontend and program types.
//! - **Must not know.** Parser state, registry storage, or the values a conversion or a total
//!   reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arrow_schema::{DataType, Schema};
use nervix_models::{
    BuiltinFunctionName, ConversionFunction, Expression as ModelExpression, FieldName, ParseAsType,
    TotalFunction,
};

use super::{
    FrontendError, FrontendErrorKind, FrontendResult, SemanticScopePolicy,
    lower_expression_with_span, lower_result, operation_span,
};
use crate::{
    cast::ConversionKind,
    program::{CastFailure, Expr, FunctionName, Span, SpannedExpr, Total},
};

/// The result position of an assignment, shared by the full value and its conditional results.
/// Resolve the field only when an expression asks for its type.
#[derive(Clone, Copy)]
pub enum DeclaredResult<'a> {
    Field {
        schema: &'a dyn AssignmentTypes,
        field: &'a FieldName,
    },
    Type(&'a DataType),
}

/// Supplies the types already declared by the owner of an assignment.
pub trait AssignmentTypes {
    fn field_type(&self, field: &FieldName, span: Span) -> FrontendResult<DataType>;
}

impl AssignmentTypes for Schema {
    fn field_type(&self, field: &FieldName, span: Span) -> FrontendResult<DataType> {
        let output = self.field_with_name(field.as_str()).map_err(|_| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownOutputSetTarget {
                    field: field.clone(),
                },
            )
        })?;
        Ok(output.data_type().clone())
    }
}

impl DeclaredResult<'_> {
    pub(super) fn data_type(self, span: Span) -> FrontendResult<DataType> {
        match self {
            Self::Field { schema, field } => schema.field_type(field, span),
            Self::Type(data_type) => Ok(data_type.clone()),
        }
    }
}

/// Lowers the whole value of one declared assignment.
pub fn lower_assignment_value(
    expression: &ModelExpression,
    scope_policy: SemanticScopePolicy<'_>,
    target: DeclaredResult<'_>,
) -> FrontendResult<SpannedExpr> {
    lower_result(expression, scope_policy, operation_span(0), Some(target))
}

pub(super) fn lower_conversion(
    expression: &ModelExpression,
    function: ConversionFunction,
    target: Option<&ParseAsType>,
    scope_policy: SemanticScopePolicy<'_>,
    span: Span,
    declared_result: Option<DeclaredResult<'_>>,
) -> FrontendResult<Expr> {
    let data_type = match (target, declared_result) {
        (Some(target), _) => target.arrow_data_type(),
        (None, Some(declared)) => declared.data_type(span)?,
        (None, None) => {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::MissingConversionTarget { function },
            ));
        }
    };
    let (kind, on_failure) = match function {
        ConversionFunction::Cast => (ConversionKind::Cast, CastFailure::Error),
        ConversionFunction::TryCast => (ConversionKind::Cast, CastFailure::Null),
        ConversionFunction::Parse => (ConversionKind::Parse, CastFailure::Error),
        ConversionFunction::TryParse => (ConversionKind::Parse, CastFailure::Null),
    };
    Ok(Expr::Cast {
        expr: Box::new(lower_expression_with_span(expression, scope_policy, span)?),
        data_type,
        kind,
        on_failure,
    })
}

/// Lowers a call of `total`, written `function`, over the lowered `args`. Its result type is the
/// type the call wrote after its name or the type of the declared assignment the whole call fills.
pub(super) fn lower_total(
    function: &BuiltinFunctionName,
    total: TotalFunction,
    written: Option<&ParseAsType>,
    args: Vec<SpannedExpr>,
    span: Span,
    declared_result: Option<DeclaredResult<'_>>,
) -> FrontendResult<Expr> {
    let result = match (written, declared_result) {
        (Some(written), _) => written.arrow_data_type(),
        (None, Some(declared)) => declared.data_type(span)?,
        (None, None) => {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::MissingTotalResultType {
                    function: function.clone(),
                    total,
                },
            ));
        }
    };
    Ok(Expr::Call {
        function: FunctionName::Total(Total {
            function: total,
            result,
        }),
        args,
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;
    use crate::{
        frontend::{
            lower_expression, lower_transforming_route,
            tests::{assert_frontend_error, construction, expression, nullable_schema},
        },
        program::FieldRef,
    };

    #[test]
    fn a_route_conversion_uses_its_output_type_and_reads_the_working_message() {
        let input = nullable_schema(&[("raw", DataType::Utf8)]);
        let output = nullable_schema(&[("raw", DataType::Utf8), ("amount", DataType::Int64)]);
        let route = lower_transforming_route(
            &construction("SET amount = TRY_PARSE(message.raw)"),
            &input,
            &output,
        )
        .assured("the working message holds the uninitialized input field");
        let [(_, value)] = route.inner.set.as_slice() else {
            panic!(
                "the route lowers one assignment, found {:?}",
                route.inner.set
            );
        };
        let Expr::Cast {
            expr: operand,
            data_type: DataType::Int64,
            kind: ConversionKind::Parse,
            on_failure: CastFailure::Null,
            ..
        } = &value.inner
        else {
            panic!(
                "TRY_PARSE takes the declared field type and yields null on failure, found \
                 {value:?}"
            );
        };
        assert_eq!(
            operand.inner,
            Expr::FieldRef(FieldRef {
                relay: "input".to_string(),
                field: "raw".to_string(),
            }),
            "the operand reads the working message field from the input"
        );
    }

    #[test]
    fn full_conditional_results_take_the_declared_field_type() {
        let value = expression(
            "CASE input.kind
                WHEN 'raw' THEN PARSE(input.raw)
                WHEN 'typed' THEN IF input.good THEN CAST(input.value) ELSE TRY_CAST(input.other) \
             END
                ELSE TRY_PARSE(input.raw)
            END",
        );
        let lowered = lower_assignment_value(
            &value,
            SemanticScopePolicy::read_only("input"),
            DeclaredResult::Type(&DataType::UInt16),
        )
        .assured("every conversion is the whole result of a selected arm");
        let Expr::Case {
            branches,
            else_result,
            ..
        } = &lowered.inner
        else {
            panic!("the assignment is a CASE");
        };
        let Expr::Case {
            branches: inner_branches,
            else_result: inner_else,
            ..
        } = &branches[1].result.inner
        else {
            panic!("the second branch is an IF");
        };
        for (arm, expected_kind, expected_failure) in [
            (
                &branches[0].result,
                ConversionKind::Parse,
                CastFailure::Error,
            ),
            (
                &inner_branches[0].result,
                ConversionKind::Cast,
                CastFailure::Error,
            ),
            (
                inner_else.as_deref().assured("the IF writes ELSE"),
                ConversionKind::Cast,
                CastFailure::Null,
            ),
            (
                else_result.as_deref().assured("the CASE writes ELSE"),
                ConversionKind::Parse,
                CastFailure::Null,
            ),
        ] {
            let Expr::Cast {
                data_type,
                kind,
                on_failure,
                ..
            } = &arm.inner
            else {
                panic!("each full result must be a lowered conversion");
            };
            assert_eq!(data_type, &DataType::UInt16);
            assert_eq!(*kind, expected_kind);
            assert_eq!(*on_failure, expected_failure);
        }
    }

    #[test]
    fn only_a_whole_assignment_value_or_result_arm_can_omit_its_type() {
        let scope = SemanticScopePolicy::read_only("input");
        for source in [
            "abs(PARSE(input.raw))",
            "CAST::<I64>(PARSE(input.raw))",
            "PARSE(input.raw) + 1",
            "1 BETWEEN PARSE(input.raw) AND 10",
            "1 IN (PARSE('1'))",
            "[PARSE(input.raw)]",
            "IF PARSE(input.raw) THEN 1 ELSE 0 END",
            "CASE PARSE(input.raw) WHEN 1 THEN 2 ELSE 3 END",
            "CASE input.value WHEN PARSE(input.raw) THEN 1 ELSE 0 END",
            "abs(IF input.good THEN PARSE(input.raw) ELSE 0 END)",
        ] {
            assert_frontend_error(
                lower_assignment_value(
                    &expression(source),
                    scope,
                    DeclaredResult::Type(&DataType::Int64),
                ),
                FrontendErrorKind::MissingConversionTarget {
                    function: ConversionFunction::Parse,
                },
            );
        }

        for source in [
            "PARSE(input.raw)",
            "IF input.good THEN PARSE(input.raw) ELSE 0 END",
        ] {
            assert_frontend_error(
                lower_expression(&expression(source), scope),
                FrontendErrorKind::MissingConversionTarget {
                    function: ConversionFunction::Parse,
                },
            );
        }
    }

    fn settled_total(lowered: &SpannedExpr) -> (&Total, usize) {
        let Expr::Call {
            function: FunctionName::Total(total),
            args,
        } = &lowered.inner
        else {
            panic!("a total lowers to a total call, found {lowered:?}");
        };
        (total, args.len())
    }

    #[test]
    fn a_whole_total_and_each_whole_conditional_result_take_the_declared_field_type() {
        let scope = SemanticScopePolicy::read_only("input");
        for (source, function) in [
            ("SUM(input.small)", TotalFunction::Sum),
            ("avg(input.small)", TotalFunction::Avg),
            ("mean(input.values)", TotalFunction::Mean),
        ] {
            let lowered = lower_assignment_value(
                &expression(source),
                scope,
                DeclaredResult::Type(&DataType::Int64),
            )
            .assured("a whole total takes the declared field type");
            let (total, arguments) = settled_total(&lowered);
            assert_eq!(total.function, function);
            assert_eq!(total.result, DataType::Int64);
            assert_eq!(arguments, 1);
        }
        let lowered = lower_assignment_value(
            &expression("IF input.big THEN SUM(input.small) ELSE sum::<I16>(input.values) END"),
            scope,
            DeclaredResult::Type(&DataType::UInt16),
        )
        .assured("each whole result arm takes the declared field type unless it writes one");
        let Expr::Case {
            branches,
            else_result,
            ..
        } = &lowered.inner
        else {
            panic!("the assignment is an IF");
        };
        assert_eq!(
            settled_total(&branches[0].result).0.result,
            DataType::UInt16
        );
        assert_eq!(
            settled_total(else_result.as_deref().assured("the IF writes ELSE"))
                .0
                .result,
            DataType::Int16
        );
    }

    #[test]
    fn a_written_result_type_needs_no_declared_assignment() {
        let lowered = lower_expression(
            &expression("SUM::<U64>(input.small)"),
            SemanticScopePolicy::read_only("input"),
        )
        .assured("a written result type settles the total anywhere");
        assert_eq!(settled_total(&lowered).0.result, DataType::UInt64);
    }

    #[test]
    fn only_a_whole_assignment_value_or_result_arm_can_omit_a_total_result_type() {
        let scope = SemanticScopePolicy::read_only("input");
        for (source, written, total) in [
            ("SUM(input.small) > 300", "sum", TotalFunction::Sum),
            ("abs(AVG(input.small))", "avg", TotalFunction::Avg),
            ("[mean(input.values)]", "mean", TotalFunction::Mean),
            ("CAST::<I64>(sum(input.values))", "sum", TotalFunction::Sum),
            (
                "IF sum(input.values) > 0 THEN 1 ELSE 0 END",
                "sum",
                TotalFunction::Sum,
            ),
        ] {
            assert_frontend_error(
                lower_assignment_value(
                    &expression(source),
                    scope,
                    DeclaredResult::Type(&DataType::Int64),
                ),
                FrontendErrorKind::MissingTotalResultType {
                    function: BuiltinFunctionName::parse(written)
                        .assured("each total spells a valid name"),
                    total,
                },
            );
        }
        assert_frontend_error(
            lower_expression(&expression("SUM(input.small)"), scope),
            FrontendErrorKind::MissingTotalResultType {
                function: BuiltinFunctionName::parse("sum").assured("sum is a valid name"),
                total: TotalFunction::Sum,
            },
        );
        let missing = lower_expression(&expression("AVG(input.small) > 1.0"), scope)
            .expect_err("an average inside a comparison needs a written type");
        assert_eq!(
            missing.current_context().kind.to_string(),
            "avg needs a result type here. Write avg::<F64>(...) with the intended type"
        );
    }

    #[test]
    fn a_written_result_type_after_any_other_builtin_is_refused() {
        let abs = ModelExpression::Call {
            function: BuiltinFunctionName::parse("abs").assured("abs is a valid name"),
            arguments: vec![expression("input.small")],
            result_type: Some(ParseAsType::I64),
        };
        assert_frontend_error(
            lower_expression(&abs, SemanticScopePolicy::read_only("input")),
            FrontendErrorKind::UnchosenResultType {
                function: BuiltinFunctionName::parse("abs").assured("abs is a valid name"),
            },
        );
    }
}
