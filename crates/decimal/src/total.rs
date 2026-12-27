//! Exact totals, averages and dot products over fixed-digit decimal unscaled values.
//!
//! Layer: primitives.
//!
//! - **Owns.** Exact running accumulation and subtraction of unscaled decimal or integer values
//!   without wrapping before read; exact decimal totals at any target scale no smaller than the
//!   source scale; exact truncated decimal averages at any target scale; and exact decimal dot
//!   products.
//! - **Depends on.** The digits, values and 256/512-bit integers of this crate, plus `BigInt` only
//!   when a 256-bit dot product's intermediate sum exceeds 512 bits.
//! - **Must not know.** Window retention, Arrow arrays, VM registers or anything in Nervix.
//!
//! Totals accumulate in 256 bits (`i256`) with overflow checks and widen to 512 bits (`I512`) only
//! when a sum of wide decimals exceeds 256 bits, so a total never wraps before it is read or after
//! rows are subtracted, and fails only when the requested result does not fit the target digits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use arrow_buffer::i256;
use bigdecimal::num_bigint::BigInt;
use bnum::types::I512;
use meticulous::OptionExt as _;

use crate::{
    DecimalDigits, DecimalValue, big_to_i256,
    unscaled::{Integer as _, Quotient, Unscaled as _},
};

/// The exact running sum of unscaled values, kept in 256 bits until a sum of wide decimals needs
/// 512 bits.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ExactSum {
    Bits256(i256),
    Bits512(I512),
}

impl Default for ExactSum {
    fn default() -> Self {
        Self::Bits256(i256::ZERO)
    }
}

impl ExactSum {
    fn as_i512(&self) -> I512 {
        match *self {
            Self::Bits256(sum) => sum.widened(),
            Self::Bits512(sum) => sum,
        }
    }

    fn add_i256(&mut self, value: i256) {
        match self {
            Self::Bits256(sum) => {
                if let Some(next) = sum.checked_add(value) {
                    *sum = next;
                } else {
                    let widened = sum.widened().plus(value.widened()).assured(
                        "an in-memory sum of 76-digit decimals stays well within 512 bits",
                    );
                    *self = Self::Bits512(widened);
                }
            }
            Self::Bits512(sum) => {
                *sum = sum
                    .plus(value.widened())
                    .assured("an in-memory sum of 76-digit decimals stays well within 512 bits");
            }
        }
    }

    fn sub_i256(&mut self, value: i256) {
        match self {
            Self::Bits256(sum) => {
                if let Some(next) = sum.checked_sub(value) {
                    *sum = next;
                } else {
                    let widened = sum.widened().minus(value.widened()).assured(
                        "an in-memory sum of 76-digit decimals stays well within 512 bits",
                    );
                    *self = Self::Bits512(widened);
                }
            }
            Self::Bits512(sum) => {
                *sum = sum
                    .minus(value.widened())
                    .assured("an in-memory sum of 76-digit decimals stays well within 512 bits");
            }
        }
    }
}

/// Exact accumulation of present unscaled decimal (or integer) values and their count.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExactTotal {
    values: u64,
    sum: ExactSum,
}

impl ExactTotal {
    /// An exact total built from an already-accumulated integer count and 128-bit sum.
    pub fn from_integer_sum(values: u64, sum: i128) -> Self {
        Self {
            values,
            sum: ExactSum::Bits256(i256::from_i128(sum)),
        }
    }

    /// How many present values contributed to the total.
    pub const fn count(&self) -> u64 {
        self.values
    }

    /// Adds one 128-bit unscaled value to the total.
    #[inline]
    pub fn add_i128(&mut self, value: i128) {
        self.add_i256(i256::from_i128(value));
    }

    /// Subtracts one previously added 128-bit unscaled value from the total.
    #[inline]
    pub fn sub_i128(&mut self, value: i128) {
        self.sub_i256(i256::from_i128(value));
    }

    /// Adds one 256-bit unscaled value to the total.
    #[inline]
    pub fn add_i256(&mut self, value: i256) {
        self.values = self
            .values
            .checked_add(1)
            .assured("an in-memory collection cannot retain 2^64 rows");
        self.sum.add_i256(value);
    }

    /// Subtracts one previously added 256-bit unscaled value from the total.
    #[inline]
    pub fn sub_i256(&mut self, value: i256) {
        self.values = self
            .values
            .checked_sub(1)
            .verified("retracted values were counted when admitted");
        self.sum.sub_i256(value);
    }

    /// The exact sum in `target`, whose scale is at least `source_scale`, or `None` when the sum
    /// does not fit `target` (or `target.scale() < source_scale`).
    pub fn sum_into(&self, source_scale: u8, target: DecimalDigits) -> Option<DecimalValue> {
        let shift = target.scale().checked_sub(source_scale)?;
        if shift == 0
            && let ExactSum::Bits256(sum) = self.sum
        {
            return DecimalValue::new(sum, target).ok();
        }
        let factor = I512::power_of_ten(shift)
            .assured("a difference of two decimal scales is at most 76, which 512 bits hold");
        let scaled = self.sum.as_i512().times(factor)?;
        let unscaled = i256::narrowed(scaled)?;
        DecimalValue::new(unscaled, target).ok()
    }

    /// The exact average (`sum / count`) in `target`, with digits past `target.scale()` cut toward
    /// zero as `/` cuts them, or `None` when `count == 0` or the quotient does not fit `target`.
    pub fn average_into(&self, source_scale: u8, target: DecimalDigits) -> Option<DecimalValue> {
        if self.values == 0 {
            return None;
        }
        let target_scale = target.scale();
        if target_scale >= source_scale {
            let shift = target_scale
                .checked_sub(source_scale)
                .verified("target_scale >= source_scale was checked above");
            if let ExactSum::Bits256(sum) = self.sum
                && let Some(factor) = i256::power_of_ten(shift)
                && let Some(scaled) = sum.times(factor)
            {
                let divisor = i256::from_i128(i128::from(self.values));
                let quotient = scaled.divided_by(divisor)?.whole;
                return DecimalValue::new(quotient, target).ok();
            }
            let sum = self.sum.as_i512();
            let count = I512::from(self.values);
            let factor = I512::power_of_ten(shift)
                .assured("a difference of two decimal scales is at most 76, which 512 bits hold");
            let quotient = if let Some(scaled) = sum.times(factor) {
                scaled.divided_by(count)?.whole
            } else {
                // Split `sum = whole * count + remainder`: both parts share `sum`'s sign, so
                // `whole * factor + (remainder * factor) / count` truncates toward zero identically
                // to `(sum * factor) / count` without overflowing 512 bits on the remainder term.
                let Quotient { whole, remainder } = sum.divided_by(count)?;
                let high = whole.times(factor)?;
                let low = remainder
                    .times(factor)
                    .assured("a remainder below 2^64 times 10^76 stays well within 512 bits")
                    .divided_by(count)
                    .verified("count is nonzero")
                    .whole;
                high.plus(low)?
            };
            let unscaled = i256::narrowed(quotient)?;
            DecimalValue::new(unscaled, target).ok()
        } else {
            let shift = source_scale
                .checked_sub(target_scale)
                .verified("target_scale < source_scale was checked above");
            let sum = self.sum.as_i512();
            let factor = I512::power_of_ten(shift)
                .assured("a difference of two decimal scales is at most 76, which 512 bits hold");
            let divisor = I512::from(self.values)
                .times(factor)
                .assured("a count below 2^64 times 10^76 stays well within 512 bits");
            let quotient = sum.divided_by(divisor)?.whole;
            let unscaled = i256::narrowed(quotient)?;
            DecimalValue::new(unscaled, target).ok()
        }
    }
}

/// Exact sum of products for a decimal dot product, kept in 256 bits on the common path, widened
/// to 512 bits for wide products, and falling back to `BigInt` only if intermediate 512-bit sums
/// overflow.
#[derive(Debug, Clone)]
enum ExactDotSum {
    Bits256(i256),
    Bits512(I512),
    Big(BigInt),
}

impl Default for ExactDotSum {
    fn default() -> Self {
        Self::Bits256(i256::ZERO)
    }
}

/// Exact accumulator for the dot product of two decimal vectors.
#[derive(Debug, Clone, Default)]
pub struct DecimalDot {
    sum: ExactDotSum,
}

impl DecimalDot {
    /// Adds `left * right` for two 128-bit unscaled decimal values.
    #[inline]
    pub fn add_i128_pair(&mut self, left: i128, right: i128) {
        let product = i256::from_i128(left)
            .checked_mul(i256::from_i128(right))
            .assured("the product of two 128-bit values fits 256 bits");
        self.add_i256(product);
    }

    /// Adds `left * right` for two 256-bit unscaled decimal values.
    #[inline]
    pub fn add_i256_pair(&mut self, left: i256, right: i256) {
        if let Some(product) = left.times(right) {
            self.add_i256(product);
            return;
        }
        let product = left
            .widened()
            .times(right.widened())
            .assured("the product of two 256-bit values fits 512 bits");
        self.add_i512(product);
    }

    fn add_i256(&mut self, product: i256) {
        match &mut self.sum {
            ExactDotSum::Bits256(sum) => {
                if let Some(next) = sum.checked_add(product) {
                    *sum = next;
                } else {
                    let widened = sum
                        .widened()
                        .plus(product.widened())
                        .assured("adding two 256-bit values fits 512 bits");
                    self.sum = ExactDotSum::Bits512(widened);
                }
            }
            ExactDotSum::Bits512(_) | ExactDotSum::Big(_) => self.add_i512(product.widened()),
        }
    }

    fn add_i512(&mut self, product: I512) {
        match &mut self.sum {
            ExactDotSum::Bits256(sum) => {
                let sum_512 = sum.widened();
                if let Some(next) = sum_512.plus(product) {
                    self.sum = ExactDotSum::Bits512(next);
                } else {
                    self.sum = ExactDotSum::Big(i512_to_bigint(sum_512) + i512_to_bigint(product));
                }
            }
            ExactDotSum::Bits512(sum) => {
                if let Some(next) = sum.plus(product) {
                    *sum = next;
                } else {
                    self.sum = ExactDotSum::Big(i512_to_bigint(*sum) + i512_to_bigint(product));
                }
            }
            ExactDotSum::Big(sum) => {
                *sum += i512_to_bigint(product);
            }
        }
    }

    /// Validates the exact dot product against `target` (the digits of one multiplication), or
    /// returns `None` when the total does not fit `target`.
    pub fn finish(&self, target: DecimalDigits) -> Option<DecimalValue> {
        let unscaled = match &self.sum {
            ExactDotSum::Bits256(sum) => *sum,
            ExactDotSum::Bits512(sum) => i256::narrowed(*sum)?,
            ExactDotSum::Big(sum) => big_to_i256(sum)?,
        };
        DecimalValue::new(unscaled, target).ok()
    }
}

fn i512_to_bigint(value: I512) -> BigInt {
    let mut bytes = [0_u8; 64];
    for (chunk, word) in bytes
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip(value.to_bits().digits())
    {
        *chunk = word.to_le_bytes();
    }
    BigInt::from_signed_bytes_le(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digits(p: u64, s: u64) -> DecimalDigits {
        DecimalDigits::new(p, s).expect("valid test digits")
    }

    #[test]
    fn exact_total_sum_and_average_match_ticket_example() {
        let mut total = ExactTotal::default();
        total.add_i128(50_000);
        total.add_i128(40_000);
        total.add_i128(30_100);
        assert_eq!(
            total
                .sum_into(2, digits(15, 2))
                .expect("sum fits")
                .to_string(),
            "1201.00"
        );
        assert_eq!(
            total
                .average_into(2, digits(9, 6))
                .expect("average fits")
                .to_string(),
            "400.333333"
        );
        // Smaller scale for SUM is refused (None), while AVG cuts digits toward zero.
        assert_eq!(total.sum_into(2, digits(15, 1)), None);
        assert_eq!(
            total
                .average_into(2, digits(9, 0))
                .expect("truncated average fits")
                .to_string(),
            "400"
        );
        // Retract 500.00 -> remaining 701.00 / 2 = 350.50
        total.sub_i128(50_000);
        assert_eq!(
            total
                .sum_into(2, digits(15, 2))
                .expect("sum fits")
                .to_string(),
            "701.00"
        );
        assert_eq!(
            total
                .average_into(2, digits(9, 2))
                .expect("average fits")
                .to_string(),
            "350.50"
        );
    }

    #[test]
    fn wide_total_widens_past_256_bits_and_retracts_exactly() {
        let max_76 = DecimalDigits::new(76, 0).expect("valid");
        let huge = i256::from_string(
            "9999999999999999999999999999999999999999999999999999999999999999999999999999",
        )
        .expect("fits i256");
        let mut total = ExactTotal::default();
        for _ in 0..10 {
            total.add_i256(huge);
        }
        // Sum exceeds 256 bits -> sum_into overflows, but average of ten equal values still fits!
        assert_eq!(total.sum_into(0, max_76), None);
        assert_eq!(
            total.average_into(0, max_76).expect("avg fits").unscaled(),
            huge
        );
        // Retract 9 of them -> remaining sum is exact!
        for _ in 0..9 {
            total.sub_i256(huge);
        }
        assert_eq!(
            total
                .sum_into(0, max_76)
                .expect("sum fits again")
                .unscaled(),
            huge
        );
    }

    #[test]
    fn decimal_dot_cancels_large_products_without_overflow() {
        let max_75 = i256::from_string(
            "1000000000000000000000000000000000000000000000000000000000000000000000000000",
        )
        .expect("fits i256");
        let mut dot = DecimalDot::default();
        for _ in 0..10 {
            dot.add_i256_pair(max_75, max_75);
        }
        for _ in 0..10 {
            dot.add_i256_pair(max_75, max_75.wrapping_neg());
        }
        dot.add_i256_pair(i256::from_i128(3), i256::from_i128(4));
        let target = digits(76, 0);
        assert_eq!(
            dot.finish(target).expect("cancelled sum fits").unscaled(),
            i256::from_i128(12)
        );
    }
}
