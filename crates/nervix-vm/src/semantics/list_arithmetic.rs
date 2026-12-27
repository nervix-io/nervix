//! Exact signatures for explicit arithmetic over list elements.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Arithmetic function identities, numeric leaf types and fixed shape preservation.
//! - **Depends on.** The VM semantic catalog and Arrow type vocabulary.
//! - **Must not know.** Registers, payload values, graph execution or scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns list arithmetic signatures")
)]

use super::*;

/// An explicit arithmetic operation over the numeric leaves of an ARRAY or VEC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListArithmetic {
    Add,
    Subtract,
    Multiply,
    Divide,
    AddScalar,
    SubtractScalar,
    MultiplyScalar,
    DivideScalar,
    AbsoluteValue,
}

impl ListArithmetic {
    pub(crate) const fn has_scalar(self) -> bool {
        matches!(
            self,
            Self::AddScalar | Self::SubtractScalar | Self::MultiplyScalar | Self::DivideScalar
        )
    }

    pub(crate) fn arithmetic(self) -> Option<crate::numeric::Arithmetic> {
        use crate::numeric::Arithmetic;
        match self {
            Self::Add | Self::AddScalar => Some(Arithmetic::Add),
            Self::Subtract | Self::SubtractScalar => Some(Arithmetic::Sub),
            Self::Multiply | Self::MultiplyScalar => Some(Arithmetic::Mul),
            Self::Divide | Self::DivideScalar => Some(Arithmetic::Div),
            Self::AbsoluteValue => None,
        }
    }

    pub(super) fn output_type(
        self,
        function: &FunctionName,
        arguments: &[DataType],
        span: std::ops::Range<usize>,
    ) -> error_stack::Result<DataType, CompileError> {
        let arity = if let Self::AbsoluteValue = self { 1 } else { 2 };
        require_builtin_arity_exact(function, arguments, arity, span.clone())?;
        let element = list_element_type(function, &arguments[0], ListElements::Any, span.clone())?;
        let (left_widths, left_leaf) = self.numeric_shape(function, &arguments[0], span.clone())?;
        if let Self::AbsoluteValue = self {
            return Ok(arguments[0].clone());
        }
        let arithmetic = self
            .arithmetic()
            .verified("every non-absolute list arithmetic operation maps to an arithmetic op");
        if self.has_scalar() {
            let result_leaf =
                self.combine_leaves(function, arithmetic, left_leaf, &arguments[1], span.clone())?;
            let variable = matches!(&arguments[0], DataType::List(_));
            return Ok(Self::build_list_type(
                &arguments[0],
                &left_widths,
                result_leaf,
                variable,
            ));
        }
        let other = list_element_type(function, &arguments[1], ListElements::Any, span.clone())?;
        let (right_widths, right_leaf) =
            self.numeric_shape(function, &arguments[1], span.clone())?;
        if left_widths != right_widths {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::TypeMismatch,
                message: format!(
                    "function '{}' requires exact matching element shapes, found {element:?} and \
                     {other:?}",
                    function.as_str()
                ),
                span: span.into(),
            }));
        }
        let result_leaf =
            self.combine_leaves(function, arithmetic, left_leaf, right_leaf, span.clone())?;
        match (&arguments[0], &arguments[1]) {
            (DataType::FixedSizeList(_, left), DataType::FixedSizeList(_, right)) => {
                if left != right {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "function '{}' requires equal ARRAY widths, found {left} and {right}",
                            function.as_str()
                        ),
                        span: span.into(),
                    }));
                }
                Ok(Self::build_list_type(
                    &arguments[0],
                    &left_widths,
                    result_leaf,
                    false,
                ))
            }
            _ => Ok(Self::build_list_type(
                &arguments[0],
                &left_widths,
                result_leaf,
                true,
            )),
        }
    }

    fn combine_leaves(
        self,
        function: &FunctionName,
        arithmetic: crate::numeric::Arithmetic,
        left: &DataType,
        right: &DataType,
        span: std::ops::Range<usize>,
    ) -> error_stack::Result<DataType, CompileError> {
        match (DecimalType::of_arrow(left), DecimalType::of_arrow(right)) {
            (Some(left_dec), Some(right_dec)) => {
                let digits = arithmetic
                    .decimal_digits(left_dec.digits(), right_dec.digits())
                    .map_err(|refusal| {
                        Report::new(CompileError {
                            code: CompileErrorCode::UnsupportedFunction,
                            message: format!(
                                "function '{}' is not valid for {left:?} and {right:?}: {refusal}",
                                function.as_str()
                            ),
                            span: span.into(),
                        })
                    })?;
                Ok(DecimalType::from(digits).arrow_data_type())
            }
            (Some(_), None) | (None, Some(_)) => {
                if is_numeric_type(left) || is_numeric_type(right) {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "function '{}' requires matching operand types, found {left:?} and \
                             {right:?}: a DECIMAL combines only with a DECIMAL, so convert the \
                             other number with CAST::<DECIMAL<p, s>>(...), or write a constant as \
                             PARSE::<DECIMAL<p, s>>('...')",
                            function.as_str()
                        ),
                        span: span.into(),
                    }));
                }
                self.require_equal(function, left, right, span)?;
                Ok(left.clone())
            }
            (None, None) => {
                self.require_equal(function, left, right, span)?;
                Ok(left.clone())
            }
        }
    }

    fn build_list_type(
        outer: &DataType,
        inner_widths: &[i32],
        leaf: DataType,
        variable: bool,
    ) -> DataType {
        let mut element = leaf;
        for &width in inner_widths.iter().rev() {
            element =
                DataType::FixedSizeList(StdArc::new(Field::new("item", element, false)), width);
        }
        let field = StdArc::new(Field::new("item", element, false));
        if !variable && let DataType::FixedSizeList(_, width) = outer {
            return DataType::FixedSizeList(field, *width);
        }
        DataType::List(field)
    }

    fn numeric_shape<'a>(
        self,
        function: &FunctionName,
        list: &'a DataType,
        span: std::ops::Range<usize>,
    ) -> error_stack::Result<(Vec<i32>, &'a DataType), CompileError> {
        let (DataType::List(field) | DataType::FixedSizeList(field, _)) = list else {
            unreachable!("list_element_type validated the outer list above");
        };
        let mut field = field;
        let mut inner_widths = Vec::new();
        let leaf = loop {
            if field.is_nullable() {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::UnsupportedFunction,
                    message: format!(
                        "function '{}' requires non-null list elements",
                        function.as_str()
                    ),
                    span: span.into(),
                }));
            }
            let leaf = field.data_type();
            let DataType::FixedSizeList(inner, width) = leaf else {
                break leaf;
            };
            inner_widths.push(*width);
            field = inner;
        };
        let register = require_supported_register_type(function, leaf, span.clone())?;
        require_numeric_arg(function, register, span)?;
        Ok((inner_widths, leaf))
    }

    fn require_equal(
        self,
        function: &FunctionName,
        expected: &DataType,
        actual: &DataType,
        span: std::ops::Range<usize>,
    ) -> error_stack::Result<(), CompileError> {
        if expected == actual {
            return Ok(());
        }
        Err(Report::new(CompileError {
            code: CompileErrorCode::TypeMismatch,
            message: format!(
                "function '{}' requires exact matching element types, found {expected:?} and \
                 {actual:?}",
                function.as_str()
            ),
            span: span.into(),
        }))
    }
}

/// Output type of `dot` and `distance`: exact matching non-decimal numeric lists, or any pair of
/// `DECIMAL` lists (`dot` returns the product decimal type; `distance` returns `F64`).
pub(super) fn dot_or_distance_output_type(
    function: &FunctionName,
    arg_types: &[DataType],
    is_dot: bool,
    span: std::ops::Range<usize>,
) -> error_stack::Result<DataType, CompileError> {
    require_builtin_arity_exact(function, arg_types, 2, span.clone())?;
    let element = list_element_type(function, &arg_types[0], ListElements::Scalar, span.clone())?;
    let other = list_element_type(function, &arg_types[1], ListElements::Scalar, span.clone())?;
    let left_reg = require_supported_register_type(function, &element, span.clone())?;
    let right_reg = require_supported_register_type(function, &other, span.clone())?;
    require_numeric_arg(function, left_reg, span.clone())?;
    require_numeric_arg(function, right_reg, span.clone())?;
    match (
        DecimalType::of_arrow(&element),
        DecimalType::of_arrow(&other),
    ) {
        (Some(left_dec), Some(right_dec)) => {
            if is_dot {
                let digits = nervix_decimal::DecimalDigits::of_product(
                    left_dec.digits(),
                    right_dec.digits(),
                )
                .map_err(|refusal| {
                    Report::new(CompileError {
                        code: CompileErrorCode::UnsupportedFunction,
                        message: format!(
                            "function '{}' is not valid for {element:?} and {other:?}: {refusal}",
                            function.as_str()
                        ),
                        span: span.into(),
                    })
                })?;
                Ok(DecimalType::from(digits).arrow_data_type())
            } else {
                Ok(DataType::Float64)
            }
        }
        (Some(_), None) | (None, Some(_)) => Err(Report::new(CompileError {
            code: CompileErrorCode::TypeMismatch,
            message: format!(
                "function '{}' requires matching operand types, found {element:?} and {other:?}: \
                 a DECIMAL combines only with a DECIMAL, so convert the other number with \
                 CAST::<DECIMAL<p, s>>(...)",
                function.as_str()
            ),
            span: span.into(),
        })),
        (None, None) => {
            if element != other {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::TypeMismatch,
                    message: format!(
                        "function '{}' requires exact matching element types, found {element:?} \
                         and {other:?}",
                        function.as_str()
                    ),
                    span: span.into(),
                }));
            }
            if is_dot {
                Ok(element)
            } else {
                Ok(DataType::Float64)
            }
        }
    }
}
