//! Decimal columns in SQL emitter destinations.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Finding mapped decimals in an Arrow schema and checking an exact amount against
//!   a SQL column's declared digits.
//! - **Depends on.** The mapped Arrow schema and canonical decimal text.
//! - **Must not know.** Database catalogs, drivers, or emitter lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns shared SQL decimal value checks")
)]

use arrow_schema::{DataType, Schema};
use meticulous::{OptionExt as _, ResultExt as _};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlDecimalShape {
    Scalar,
    List,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MappedSqlDecimal {
    pub index: usize,
    pub shape: SqlDecimalShape,
}

impl MappedSqlDecimal {
    /// Which projected fields contain decimals, in mapping order.
    pub fn in_schema(schema: &Schema) -> Vec<Self> {
        let mut mappings = Vec::new();
        for (index, field) in schema.fields().iter().enumerate() {
            let mut leaf = field.data_type();
            let mut shape = SqlDecimalShape::Scalar;
            while let DataType::List(item) | DataType::FixedSizeList(item, _) = leaf {
                shape = SqlDecimalShape::List;
                leaf = item.data_type();
            }
            if matches!(
                leaf,
                DataType::Decimal128(_, _) | DataType::Decimal256(_, _)
            ) {
                mappings.push(Self { index, shape });
            }
        }
        mappings
    }
}

/// The actual precision and scale of a constrained SQL decimal. PostgreSQL allows a negative
/// scale and a scale above the precision, so this is distinct from Plexus decimal digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlDecimalDigits {
    pub precision: u16,
    pub scale: i16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(outcome, reason = "the caller rejects a row whose decimal cannot fit")
)]
pub enum SqlDecimalRefusal {
    #[error("the column would round the decimal")]
    Rounding,
    #[error("the decimal is outside the column's precision")]
    Range,
    #[error("the column does not take negative decimals")]
    Unsigned,
}

impl SqlDecimalDigits {
    /// Checks a canonical decimal number with no exponent, as written by an Arrow decimal array.
    /// Zero fits every precision and scale. The first and last nonzero digits decide whether any
    /// significant digit would be dropped on either side of the column's permitted range.
    pub fn check(self, text: &str) -> Result<(), SqlDecimalRefusal> {
        let text = text.strip_prefix('-').unwrap_or(text);
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let whole = whole.trim_start_matches('0');
        let fraction = fraction.trim_end_matches('0');
        if whole.is_empty() && fraction.is_empty() {
            return Ok(());
        }

        let scale = i128::from(self.scale);
        let last_digit = if fraction.is_empty() {
            -Self::count_removed(whole, whole.trim_end_matches('0'))
        } else {
            Self::digit_count(fraction)
        };
        if last_digit > scale {
            return Err(SqlDecimalRefusal::Rounding);
        }
        let first_digit = if whole.is_empty() {
            -Self::count_removed(fraction, fraction.trim_start_matches('0'))
        } else {
            Self::digit_count(whole)
        };
        if first_digit > i128::from(self.precision) - scale {
            return Err(SqlDecimalRefusal::Range);
        }
        Ok(())
    }

    fn count_removed(before: &str, after: &str) -> i128 {
        let removed = before
            .len()
            .checked_sub(after.len())
            .assured("trimming only removes digits");
        i128::try_from(removed).assured("the removed digits are held in memory")
    }

    fn digit_count(digits: &str) -> i128 {
        i128::try_from(digits.len()).assured("the decimal digits are held in memory")
    }
}
