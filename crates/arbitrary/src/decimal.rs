//! Decimal types and values: digits drawn near the edges of each width, and values near the edges
//! of their digits.

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    DecimalDigits, DecimalType, DecimalValue, DecimalWidth, ParseAsType, ScalarKind, i256,
};

use crate::Arbitrary;

impl Arbitrary<'_> {
    /// The type of a `DECIMAL`: a precision from 1 to 76, landing on the edges of each width, 1,
    /// 38, 39 and 76, as often as elsewhere, and a scale from 0 to it, landing on both ends as often
    /// as between them.
    pub fn decimal_type(&mut self) -> DecimalType {
        let max = u64::from(DecimalDigits::MAX_PRECISION);
        let widest_narrow = u64::from(DecimalDigits::MAX_PRECISION_IN_128_BITS);
        let precision = match self.entropy().byte() % 3 {
            0 => self
                .entropy()
                .pick([1, widest_narrow, widest_narrow + 1, max]),
            _ => self.entropy().between(1..=max),
        };
        let scale = self.entropy().boundary_biased(0..=precision);
        DecimalType::new(precision, scale)
            .verified("the precision and scale drawn are within the bounds")
    }

    /// The type of a `DECIMAL` that `width` stores: a precision of that width, landing on its lowest
    /// and highest as often as between them, and a scale as [`Self::decimal_type`] draws it.
    pub fn decimal_type_of(&mut self, width: DecimalWidth) -> DecimalType {
        let widest_narrow = u64::from(DecimalDigits::MAX_PRECISION_IN_128_BITS);
        let precisions = match width {
            DecimalWidth::Bits128 => 1..=widest_narrow,
            DecimalWidth::Bits256 => widest_narrow + 1..=u64::from(DecimalDigits::MAX_PRECISION),
        };
        let precision = self.entropy().boundary_biased(precisions);
        let scale = self.entropy().boundary_biased(0..=precision);
        DecimalType::new(precision, scale)
            .verified("the precision and scale drawn are within the bounds")
    }

    /// A value of `decimal`: its largest or smallest, zero, one unit either side of zero, a power of
    /// ten, or any value its digits hold.
    pub fn decimal_value(&mut self, decimal: DecimalType) -> DecimalValue {
        let digits = decimal.digits();
        let bound = ten_to(u32::from(digits.precision()));
        let largest = bound
            .checked_sub(i256::ONE)
            .assured("ten to a power is positive");
        let unscaled = match self.entropy().byte() % 7 {
            0 => largest,
            1 => largest.wrapping_neg(),
            2 => i256::ZERO,
            3 => i256::ONE,
            4 => i256::MINUS_ONE,
            5 => {
                let below_precision = u64::from(digits.precision())
                    .checked_sub(1)
                    .assured("a precision is at least one");
                let exponent = self.entropy().between(0..=below_precision);
                ten_to(u32::try_from(exponent).verified("the exponent is below the precision"))
            }
            _ => {
                let mut bytes = [0_u8; 32];
                for byte in &mut bytes {
                    *byte = self.entropy().byte();
                }
                i256::from_le_bytes(bytes)
                    .checked_rem(bound)
                    .assured("a remainder by a positive power of ten never overflows")
            }
        };
        DecimalValue::new(unscaled, digits)
            .verified("every unscaled value drawn is below ten to the precision")
    }

    /// A scalar type of any kind: each type without parameters, and a `DECIMAL` of drawn digits.
    pub fn scalar_type(&mut self) -> ParseAsType {
        let kind = self.entropy().pick(ScalarKind::ALL);
        match kind.parameterless() {
            Some(ty) => ty,
            None => ParseAsType::Decimal(self.decimal_type()),
        }
    }
}

/// Ten to the power `exponent`, at most the 76th.
fn ten_to(exponent: u32) -> i256 {
    i256::from_i128(10)
        .checked_pow(exponent)
        .assured("a power of ten of at most a decimal's 76 digits fits 256 bits")
}
