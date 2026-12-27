//! Where among a parametrizer's branch keys a `WHERE` condition can find the branches it selects.
//!
//! Layer: decisions.
//! - **Owns.** Which values and bounds of a branch key's first fields the top-level `AND` conjuncts
//!   of a condition fix.
//! - **Depends on.** Structured expressions, the expression VM's rules for converting a constant, the
//!   key's declared fields and typed runtime values.
//! - **Must not know.** How a table orders its keys, who holds them, Arrow batches, sessions or
//!   clocks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::ops::Bound;

use nervix_models::{
    BinaryOperator, ConversionFunction, DurationValue, Expression, FieldScope, Literal,
    ParseAsType, RangeOperator, SchemaField, UnaryOperator,
};
use ordered_float::OrderedFloat;

use super::state_table_plan::{
    collect_conjuncts, extract_decimal, extract_float_literal, extract_signed_integer,
};
use crate::runtime_schema::RuntimeValue;

/// The branches a condition can select, named by the first fields of their keys.
///
/// The condition is still evaluated for every row of these branches. A conjunct that says nothing
/// here therefore makes a read longer, and never adds or leaves out a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct BranchSeek {
    /// The values the condition fixes for the key's first fields, in the order its schema declares
    /// them.
    pub(in crate::application) fixed: Vec<RuntimeValue>,
    /// The least value the field after them may hold.
    pub(in crate::application) lower: Bound<RuntimeValue>,
    /// The greatest value that field may hold.
    pub(in crate::application) upper: Bound<RuntimeValue>,
}

impl BranchSeek {
    /// Where `condition` can select branches whose keys declare `fields`.
    ///
    /// It goes into the key for as long as the condition fixes one field after another, and ends
    /// with what the condition asks of the first field it leaves open.
    pub(in crate::application) fn of(
        condition: Option<&Expression>,
        fields: &[SchemaField],
    ) -> Self {
        let mut conjuncts = Vec::new();
        if let Some(condition) = condition {
            collect_conjuncts(condition, &mut conjuncts);
        }
        let mut fixed = Vec::new();
        for field in fields {
            match FieldDemand::of_condition(&conjuncts, field) {
                FieldDemand::Equal(value) => fixed.push(value),
                FieldDemand::Between { lower, upper } => {
                    return Self {
                        fixed,
                        lower,
                        upper,
                    };
                }
            }
        }
        Self {
            fixed,
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        }
    }
}

/// What a condition asks of one field of the key.
enum FieldDemand {
    Equal(RuntimeValue),
    Between {
        lower: Bound<RuntimeValue>,
        upper: Bound<RuntimeValue>,
    },
}

impl FieldDemand {
    const NOTHING: Self = Self::Between {
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
    };

    /// What all `conjuncts` together ask of `field`. The first bound found for each side stands,
    /// and a second one for the same side is left to the condition.
    fn of_condition(conjuncts: &[&Expression], field: &SchemaField) -> Self {
        let mut lower = Bound::Unbounded;
        let mut upper = Bound::Unbounded;
        for conjunct in conjuncts {
            match Self::of_conjunct(conjunct, field) {
                Self::Equal(value) => return Self::Equal(value),
                Self::Between {
                    lower: least,
                    upper: greatest,
                } => {
                    if lower == Bound::Unbounded {
                        lower = least;
                    }
                    if upper == Bound::Unbounded {
                        upper = greatest;
                    }
                }
            }
        }
        Self::Between { lower, upper }
    }

    fn of_conjunct(conjunct: &Expression, field: &SchemaField) -> Self {
        match conjunct {
            Expression::Binary {
                operator,
                left,
                right,
            } => {
                if reads(left, field) {
                    Self::of_comparison(*operator, right, field)
                } else if reads(right, field) {
                    Self::of_comparison(mirrored(*operator), left, field)
                } else {
                    Self::NOTHING
                }
            }
            Expression::Range {
                operator: RangeOperator::Between,
                operand,
                low,
                high,
            } if reads(operand, field) => {
                let bound = |bound| match constant(bound, &field.ty) {
                    Some(value) => Bound::Included(value),
                    None => Bound::Unbounded,
                };
                Self::Between {
                    lower: bound(low),
                    upper: bound(high),
                }
            }
            _ => Self::NOTHING,
        }
    }

    /// What comparing `field`, on the left of `operator`, with `other` asks of it.
    fn of_comparison(operator: BinaryOperator, other: &Expression, field: &SchemaField) -> Self {
        let Some(value) = constant(other, &field.ty) else {
            return Self::NOTHING;
        };
        let (lower, upper) = match operator {
            BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom => {
                return Self::Equal(value);
            }
            BinaryOperator::GreaterThan => (Bound::Excluded(value), Bound::Unbounded),
            BinaryOperator::GreaterThanOrEqual => (Bound::Included(value), Bound::Unbounded),
            BinaryOperator::LessThan => (Bound::Unbounded, Bound::Excluded(value)),
            BinaryOperator::LessThanOrEqual => (Bound::Unbounded, Bound::Included(value)),
            _ => return Self::NOTHING,
        };
        Self::Between { lower, upper }
    }
}

/// Whether `expression` is the branch key's `field` and nothing more.
fn reads(expression: &Expression, field: &SchemaField) -> bool {
    match expression {
        Expression::Field(reference) => {
            reference.scope == FieldScope::Branch && reference.field == field.name
        }
        _ => false,
    }
}

/// The operator that says of `b` and `a` what `operator` says of `a` and `b`, for those a seek
/// reads.
fn mirrored(operator: BinaryOperator) -> BinaryOperator {
    match operator {
        BinaryOperator::GreaterThan => BinaryOperator::LessThan,
        BinaryOperator::GreaterThanOrEqual => BinaryOperator::LessThanOrEqual,
        BinaryOperator::LessThan => BinaryOperator::GreaterThan,
        BinaryOperator::LessThanOrEqual => BinaryOperator::GreaterThanOrEqual,
        symmetric => symmetric,
    }
}

/// The value of type `ty` that `expression` writes, as the condition reads it: a literal, a negated
/// literal, or either of them cast to `ty`, for a `DATETIME` the text a `PARSE` reads, and for a
/// `DECIMAL` the number of a decimal constant of any digits. Any other expression gives nothing, a
/// constant one included.
fn constant(expression: &Expression, ty: &ParseAsType) -> Option<RuntimeValue> {
    if let ParseAsType::Decimal(decimal) = ty {
        let value = extract_decimal(expression, decimal.digits())?;
        return Some(RuntimeValue::Decimal(Box::new(value)));
    }
    match expression {
        Expression::Conversion {
            expression,
            function,
            target: Some(target),
        } if target == ty => match function {
            ConversionFunction::Cast | ConversionFunction::TryCast => written_value(expression, ty),
            ConversionFunction::Parse | ConversionFunction::TryParse => {
                parsed_instant(expression, ty)
            }
        },
        written => written_value(written, ty),
    }
}

/// The value of type `ty` that a literal or a negated literal writes.
fn written_value(written: &Expression, ty: &ParseAsType) -> Option<RuntimeValue> {
    let value = match ty {
        ParseAsType::String => match written {
            Expression::Literal(Literal::String(text)) => RuntimeValue::String(text.clone()),
            _ => return None,
        },
        ParseAsType::Bool => match written {
            Expression::Literal(Literal::Bool(value)) => RuntimeValue::Bool(*value),
            _ => return None,
        },
        ParseAsType::Duration => RuntimeValue::Duration(written_duration(written)?),
        ParseAsType::U8 => RuntimeValue::U8(written_integer(written)?),
        ParseAsType::I8 => RuntimeValue::I8(written_integer(written)?),
        ParseAsType::U16 => RuntimeValue::U16(written_integer(written)?),
        ParseAsType::I16 => RuntimeValue::I16(written_integer(written)?),
        ParseAsType::U32 => RuntimeValue::U32(written_integer(written)?),
        ParseAsType::I32 => RuntimeValue::I32(written_integer(written)?),
        ParseAsType::U64 => RuntimeValue::U64(written_integer(written)?),
        ParseAsType::I64 => RuntimeValue::I64(written_integer(written)?),
        ParseAsType::F32 => RuntimeValue::F32(OrderedFloat(written_single(written)?)),
        ParseAsType::F64 => RuntimeValue::F64(OrderedFloat(extract_float_literal(written)?)),
        // No literal writes a value of these types.
        ParseAsType::Datetime
        | ParseAsType::Decimal(_)
        | ParseAsType::Bytes
        | ParseAsType::Array { .. }
        | ParseAsType::Vec { .. } => return None,
    };
    Some(value)
}

/// The integer a literal writes, when the field's type holds it.
fn written_integer<N: TryFrom<i128>>(written: &Expression) -> Option<N> {
    N::try_from(extract_signed_integer(written)?).ok()
}

/// The number a literal writes in single precision, when it converts to one.
fn written_single(written: &Expression) -> Option<f32> {
    nervix_vm::closest_f32(extract_float_literal(written)?)
}

fn written_duration(written: &Expression) -> Option<DurationValue> {
    match written {
        Expression::Literal(Literal::Duration(value)) => Some(*value),
        Expression::Unary {
            operator: UnaryOperator::Negate,
            expression,
        } => {
            let Expression::Literal(Literal::Duration(value)) = expression.as_ref() else {
                return None;
            };
            let negated = value.nanoseconds().checked_neg()?;
            Some(DurationValue::from_nanoseconds(negated))
        }
        _ => None,
    }
}

/// The instant `PARSE::<DATETIME>` reads from a literal text. A key is compared by the nanoseconds
/// since the Unix epoch, so the offset the text writes is not kept.
fn parsed_instant(expression: &Expression, ty: &ParseAsType) -> Option<RuntimeValue> {
    if *ty != ParseAsType::Datetime {
        return None;
    }
    let Expression::Literal(Literal::String(text)) = expression else {
        return None;
    };
    let instant = nervix_vm::read_datetime(text)?;
    Some(RuntimeValue::Datetime(instant.fixed_offset()))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use chrono::DateTime;
    use meticulous::ResultExt as _;
    use nervix_models::{
        DecimalType, DecimalValue, FieldName, FieldReference, Float64Literal, MembershipOperator,
    };

    use super::*;

    fn field(name: &str, ty: ParseAsType) -> SchemaField {
        SchemaField {
            name: FieldName::parse(name).assured("a valid field name"),
            ty,
            optional: false,
            sensitive: false,
        }
    }

    /// A key of a tenant and a user, whose names sort the other way.
    fn tenant_and_user() -> [SchemaField; 2] {
        [
            field("tenant", ParseAsType::String),
            field("customer", ParseAsType::U32),
        ]
    }

    fn scoped(scope: FieldScope, name: &str) -> Expression {
        Expression::Field(FieldReference::scoped(
            scope,
            FieldName::parse(name).assured("a valid field name"),
        ))
    }

    fn branch(name: &str) -> Expression {
        scoped(FieldScope::Branch, name)
    }

    fn binary(operator: BinaryOperator, left: Expression, right: Expression) -> Expression {
        Expression::Binary {
            operator,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    fn all(conjuncts: impl IntoIterator<Item = Expression>) -> Expression {
        conjuncts
            .into_iter()
            .reduce(|left, right| binary(BinaryOperator::And, left, right))
            .unwrap_or(Expression::Literal(Literal::Bool(true)))
    }

    fn integer(value: i64) -> Expression {
        Expression::Literal(Literal::I64(value))
    }

    fn float(value: f64) -> Expression {
        Expression::Literal(Literal::F64(Float64Literal::new(value)))
    }

    fn string(text: &str) -> Expression {
        Expression::Literal(Literal::String(text.to_string()))
    }

    fn duration(nanoseconds: i64) -> Expression {
        Expression::Literal(Literal::Duration(DurationValue::from_nanoseconds(
            nanoseconds,
        )))
    }

    fn negated(expression: Expression) -> Expression {
        Expression::Unary {
            operator: UnaryOperator::Negate,
            expression: Box::new(expression),
        }
    }

    fn converted(
        function: ConversionFunction,
        target: ParseAsType,
        expression: Expression,
    ) -> Expression {
        Expression::Conversion {
            expression: Box::new(expression),
            function,
            target: Some(target),
        }
    }

    fn decimal(precision: u64, scale: u64) -> ParseAsType {
        ParseAsType::Decimal(DecimalType::new(precision, scale).assured("valid test digits"))
    }

    fn tenant(name: &str) -> Expression {
        binary(BinaryOperator::Equal, branch("tenant"), string(name))
    }

    fn customer(operator: BinaryOperator, number: i64) -> Expression {
        binary(operator, branch("customer"), integer(number))
    }

    fn text(value: &str) -> RuntimeValue {
        RuntimeValue::String(value.to_string())
    }

    /// The value of a `DECIMAL<10, 2>` field.
    fn price(number: &str) -> RuntimeValue {
        let digits = DecimalType::new(10, 2)
            .assured("valid test digits")
            .digits();
        let value = DecimalValue::read(number, digits).assured("a price with two digits");
        RuntimeValue::Decimal(Box::new(value))
    }

    #[test]
    fn a_condition_fixes_fields_in_the_order_the_key_declares_them() {
        let key = tenant_and_user();
        let whole_key = all([customer(BinaryOperator::Equal, 7), tenant("acme")]);
        assert_eq!(
            BranchSeek::of(Some(&whole_key), &key),
            BranchSeek {
                fixed: vec![text("acme"), RuntimeValue::U32(7)],
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
            }
        );

        let within_a_tenant = all([
            customer(BinaryOperator::GreaterThanOrEqual, 10),
            tenant("acme"),
            customer(BinaryOperator::LessThan, 20),
        ]);
        assert_eq!(
            BranchSeek::of(Some(&within_a_tenant), &key),
            BranchSeek {
                fixed: vec![text("acme")],
                lower: Bound::Included(RuntimeValue::U32(10)),
                upper: Bound::Excluded(RuntimeValue::U32(20)),
            }
        );
    }

    #[test]
    fn a_seek_ends_at_the_first_field_the_condition_leaves_open() {
        let key = tenant_and_user();
        let everything = BranchSeek {
            fixed: Vec::new(),
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        };
        assert_eq!(BranchSeek::of(None, &key), everything);
        // Customers of one number stand apart in the order, one in every tenant.
        let one_customer = customer(BinaryOperator::Equal, 7);
        assert_eq!(BranchSeek::of(Some(&one_customer), &key), everything);
        let either_tenant = binary(BinaryOperator::Or, tenant("acme"), tenant("beta"));
        assert_eq!(BranchSeek::of(Some(&either_tenant), &key), everything);
        let some_tenants = Expression::Membership {
            operator: MembershipOperator::In,
            operand: Box::new(branch("tenant")),
            set: vec![string("acme"), string("beta")],
        };
        assert_eq!(BranchSeek::of(Some(&some_tenants), &key), everything);
        let of_the_state = binary(
            BinaryOperator::Equal,
            scoped(FieldScope::State, "tenant"),
            string("acme"),
        );
        assert_eq!(BranchSeek::of(Some(&of_the_state), &key), everything);
        let beside_a_field = binary(
            BinaryOperator::Equal,
            branch("tenant"),
            scoped(FieldScope::State, "tenant"),
        );
        assert_eq!(BranchSeek::of(Some(&beside_a_field), &key), everything);
    }

    #[test]
    fn a_comparison_means_the_same_with_its_sides_exchanged() {
        let key = [field("customer", ParseAsType::U32)];
        let value = || RuntimeValue::U32(7);
        for (operator, exchanged, lower, upper) in [
            (
                BinaryOperator::LessThan,
                BinaryOperator::GreaterThan,
                Bound::Unbounded,
                Bound::Excluded(value()),
            ),
            (
                BinaryOperator::LessThanOrEqual,
                BinaryOperator::GreaterThanOrEqual,
                Bound::Unbounded,
                Bound::Included(value()),
            ),
            (
                BinaryOperator::GreaterThan,
                BinaryOperator::LessThan,
                Bound::Excluded(value()),
                Bound::Unbounded,
            ),
            (
                BinaryOperator::GreaterThanOrEqual,
                BinaryOperator::LessThanOrEqual,
                Bound::Included(value()),
                Bound::Unbounded,
            ),
        ] {
            let expected = BranchSeek {
                fixed: Vec::new(),
                lower,
                upper,
            };
            assert_eq!(
                BranchSeek::of(Some(&customer(operator, 7)), &key),
                expected.clone()
            );
            let from_the_right = binary(exchanged, integer(7), branch("customer"));
            assert_eq!(BranchSeek::of(Some(&from_the_right), &key), expected);
        }
    }

    #[test]
    fn a_range_bounds_the_field_on_each_side_a_constant_names() {
        let key = [field("customer", ParseAsType::U32)];
        let between = |operator, high| Expression::Range {
            operator,
            operand: Box::new(branch("customer")),
            low: Box::new(integer(10)),
            high: Box::new(high),
        };
        assert_eq!(
            BranchSeek::of(Some(&between(RangeOperator::Between, integer(20))), &key),
            BranchSeek {
                fixed: Vec::new(),
                lower: Bound::Included(RuntimeValue::U32(10)),
                upper: Bound::Included(RuntimeValue::U32(20)),
            }
        );
        let up_to_a_field = between(RangeOperator::Between, scoped(FieldScope::State, "limit"));
        assert_eq!(
            BranchSeek::of(Some(&up_to_a_field), &key),
            BranchSeek {
                fixed: Vec::new(),
                lower: Bound::Included(RuntimeValue::U32(10)),
                upper: Bound::Unbounded,
            }
        );
        assert_eq!(
            BranchSeek::of(Some(&between(RangeOperator::NotBetween, integer(20))), &key),
            BranchSeek::of(None, &key)
        );
    }

    #[test]
    fn a_constant_is_read_as_the_condition_reads_it() {
        use ConversionFunction::{Cast, Parse};

        let instant = |text: &str| {
            RuntimeValue::Datetime(
                DateTime::parse_from_rfc3339(text).assured("a valid test instant"),
            )
        };
        for (ty, written, value) in [
            (ParseAsType::I64, negated(integer(5)), RuntimeValue::I64(-5)),
            (
                ParseAsType::U8,
                converted(Cast, ParseAsType::U8, integer(255)),
                RuntimeValue::U8(255),
            ),
            (
                ParseAsType::I16,
                converted(Cast, ParseAsType::I16, negated(integer(3))),
                RuntimeValue::I16(-3),
            ),
            (
                ParseAsType::F64,
                negated(float(2.5)),
                RuntimeValue::F64(OrderedFloat(-2.5)),
            ),
            (
                ParseAsType::F32,
                converted(Cast, ParseAsType::F32, float(0.1)),
                RuntimeValue::F32(OrderedFloat(0.1)),
            ),
            (
                ParseAsType::Bool,
                Expression::Literal(Literal::Bool(true)),
                RuntimeValue::Bool(true),
            ),
            (
                ParseAsType::Duration,
                negated(duration(30)),
                RuntimeValue::Duration(DurationValue::from_nanoseconds(-30)),
            ),
            (
                ParseAsType::Datetime,
                converted(
                    Parse,
                    ParseAsType::Datetime,
                    string("2026-01-01T02:00:00+02:00"),
                ),
                instant("2026-01-01T00:00:00+00:00"),
            ),
            (
                decimal(10, 2),
                converted(Parse, decimal(10, 2), string("19.9")),
                price("19.90"),
            ),
            (
                decimal(10, 2),
                converted(Parse, decimal(40, 4), string("-0.0500")),
                price("-0.05"),
            ),
            (
                decimal(10, 2),
                converted(Cast, decimal(12, 3), negated(integer(5))),
                price("-5.00"),
            ),
        ] {
            assert_eq!(constant(&written, &ty), Some(value), "{ty}");
        }
    }

    #[test]
    fn a_range_of_decimals_bounds_the_field_by_numbers_of_any_digits() {
        use ConversionFunction::Parse;

        let key = [field("price", decimal(10, 2))];
        let compared = |operator, digits, text| {
            binary(
                operator,
                branch("price"),
                converted(Parse, digits, string(text)),
            )
        };
        let within = all([
            compared(BinaryOperator::GreaterThan, decimal(10, 2), "-0.05"),
            compared(BinaryOperator::LessThanOrEqual, decimal(76, 6), "19.900000"),
        ]);
        assert_eq!(
            BranchSeek::of(Some(&within), &key),
            BranchSeek {
                fixed: Vec::new(),
                lower: Bound::Excluded(price("-0.05")),
                upper: Bound::Included(price("19.90")),
            }
        );
        // The field holds no such number, so the condition alone judges this side.
        let between_two_prices = compared(BinaryOperator::LessThan, decimal(10, 3), "19.995");
        assert_eq!(
            BranchSeek::of(Some(&between_two_prices), &key),
            BranchSeek::of(None, &key)
        );
    }

    #[test]
    fn an_expression_that_writes_no_value_of_the_field_gives_nothing() {
        use ConversionFunction::{Cast, Parse, TryCast, TryParse};

        for (ty, written) in [
            (
                ParseAsType::U8,
                converted(Cast, ParseAsType::U8, integer(256)),
            ),
            (ParseAsType::U8, negated(integer(1))),
            (
                ParseAsType::U8,
                converted(Cast, ParseAsType::U16, integer(1)),
            ),
            (ParseAsType::F64, integer(1)),
            (ParseAsType::F32, float(f64::MAX)),
            (
                ParseAsType::F32,
                converted(TryCast, ParseAsType::F32, float(1e-60)),
            ),
            (ParseAsType::String, integer(1)),
            (ParseAsType::String, Expression::Literal(Literal::Null)),
            (ParseAsType::Duration, integer(30)),
            (ParseAsType::Datetime, string("2026-01-01T00:00:00Z")),
            (
                ParseAsType::Datetime,
                converted(Parse, ParseAsType::Datetime, string("yesterday")),
            ),
            (
                ParseAsType::Datetime,
                converted(Parse, ParseAsType::Datetime, string("9999-01-01T00:00:00Z")),
            ),
            (decimal(10, 2), string("19.90")),
            (decimal(10, 2), integer(5)),
            (
                decimal(10, 2),
                converted(Parse, decimal(10, 3), string("19.995")),
            ),
            (
                decimal(4, 2),
                converted(Parse, decimal(10, 2), string("100.00")),
            ),
            (
                decimal(10, 2),
                converted(TryParse, decimal(10, 1), string("19.95")),
            ),
            (
                decimal(10, 2),
                converted(TryParse, decimal(10, 2), string("1.99e1")),
            ),
            (decimal(10, 2), converted(Cast, decimal(10, 2), float(19.9))),
            (
                ParseAsType::I64,
                converted(Cast, decimal(10, 0), integer(5)),
            ),
        ] {
            assert_eq!(constant(&written, &ty), None, "{ty}");
        }
    }
}
