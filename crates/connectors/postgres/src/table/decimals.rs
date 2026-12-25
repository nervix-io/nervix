//! PostgreSQL numeric column types and native parameters.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading the catalog's numeric precision and scale, and measuring the driver's
//!   binary representation of a numeric parameter.
//! - **Depends on.** SQLx, BigDecimal, and the SQL decimal column contract.
//! - **Must not know.** Graphs, emitter scheduling, or batching policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the PostgreSQL numeric encoding boundary")
)]

use bigdecimal::BigDecimal;
use meticulous::ResultExt as _;
use nervix_connector::{SqlDecimalDigits, SqlDecimalShape};
use sqlx::{
    Encode, Type,
    encode::IsNull,
    error::BoxDynError,
    postgres::{PgArgumentBuffer, PgHasArrayType, PgTypeInfo, Postgres},
};

use super::ColumnType;

#[derive(Debug, Clone, Copy)]
pub(super) enum NumericColumn {
    Unbounded,
    Constrained(SqlDecimalDigits),
}

#[derive(Debug, thiserror::Error)]
#[error("POSTGRES TABLE VALUES column '{column}' requires {required}")]
pub(super) struct NumericColumnRequired {
    pub(super) column: String,
    pub(super) required: &'static str,
}

impl ColumnType {
    /// The catalog prints built-in NUMERIC as `numeric` or `numeric(p,s)`, with `[]` for an array.
    pub(super) fn numeric(&self, shape: SqlDecimalShape) -> Option<NumericColumn> {
        let name = match shape {
            SqlDecimalShape::Scalar if !self.is_array => self.name.as_str(),
            SqlDecimalShape::List if self.is_array => self.name.strip_suffix("[]")?,
            _ => return None,
        };
        if name == "numeric" {
            return Some(NumericColumn::Unbounded);
        }
        let typmod = name.strip_prefix("numeric(")?.strip_suffix(')')?;
        let (precision, scale) = typmod.split_once(',')?;
        let digits = SqlDecimalDigits {
            precision: precision.parse().ok()?,
            scale: scale.parse().ok()?,
        };
        Some(NumericColumn::Constrained(digits))
    }

    /// Use the column's normal assignment coercion. The guarded catalog name still includes the
    /// decimal's precision and scale, so a change in either prevents the insert from writing.
    pub(super) fn cast_name(&self) -> &str {
        if self.name.starts_with("numeric(") {
            if self.is_array {
                "numeric[]"
            } else {
                "numeric"
            }
        } else {
            &self.name
        }
    }
}

/// SQLx's binary NUMERIC bytes. Keeping the encoding lets MAX SIZE count the actual payload
/// and lets retries bind it without converting the decimal again.
pub(super) struct NumericParameter(Vec<u8>);

impl NumericParameter {
    pub(super) fn encode(text: &str) -> Self {
        let number: BigDecimal = text
            .parse()
            .assured("Arrow renders a decimal as a canonical number");
        let mut buffer = PgArgumentBuffer::default();
        let _null = <BigDecimal as Encode<Postgres>>::encode_by_ref(&number, &mut buffer)
            .assured("every Arrow decimal fits SQLx's PostgreSQL NUMERIC encoding");
        Self(buffer.to_vec())
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }
}

impl Type<Postgres> for NumericParameter {
    fn type_info() -> PgTypeInfo {
        BigDecimal::type_info()
    }
}

impl PgHasArrayType for NumericParameter {
    fn array_type_info() -> PgTypeInfo {
        BigDecimal::array_type_info()
    }
}

impl Encode<'_, Postgres> for NumericParameter {
    fn encode_by_ref(&self, buffer: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        buffer.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn size_hint(&self) -> usize {
        self.len()
    }
}

#[cfg(test)]
mod tests {
    use nervix_connector::SqlDecimalRefusal;

    use super::*;

    fn constrained(name: &str, shape: SqlDecimalShape) -> SqlDecimalDigits {
        let catalog = ColumnType {
            name: name.to_owned(),
            is_array: shape == SqlDecimalShape::List,
        };
        let Some(NumericColumn::Constrained(digits)) = catalog.numeric(shape) else {
            panic!("the catalog declares a constrained decimal column");
        };
        digits
    }

    #[test]
    fn numeric_scale_checks_both_sides_of_the_decimal_point() {
        let digits = constrained("numeric(2,-3)", SqlDecimalShape::Scalar);
        assert_eq!(digits.check("-99000.0"), Ok(()));
        assert_eq!(digits.check("99001"), Err(SqlDecimalRefusal::Rounding));
        assert_eq!(digits.check("100000"), Err(SqlDecimalRefusal::Range));

        let digits = constrained("numeric(2,4)[]", SqlDecimalShape::List);
        assert_eq!(digits.check("-0.009900"), Ok(()));
        assert_eq!(digits.check("0.000000"), Ok(()));
        assert_eq!(digits.check("0.009901"), Err(SqlDecimalRefusal::Rounding));
        assert_eq!(digits.check("0.010000"), Err(SqlDecimalRefusal::Range));
    }
}
