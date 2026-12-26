//! Arithmetic between two decimals of any digits.
//!
//! Layer: primitives.
//!
//! - **Owns.** The digits a sum, a difference, a product, a quotient and a remainder have for the
//!   digits of their operands, with the product refused whose digits after the point no result
//!   holds; and the unscaled result of each, exact but for the digits a quotient cuts, or its
//!   absence where it has more digits than the result holds or the divisor is zero.
//! - **Depends on.** The digits and the integers of this crate.
//! - **Must not know.** The operators, functions or statements that calculate, how an absent result
//!   is reported, or anything in Nervix.
//!
//! An operation is prepared once from the digits of its operands and then calculates any number of
//! pairs. It calculates in `N`, an integer that stores both operands and the result: `i128` where
//! all three have at most 38 digits, and `i256` otherwise. Where a step of a calculation does not
//! fit `N`, that calculation is repeated in the next wider integer, so a result is absent only when
//! the exact one does not fit, never because a step on the way did not.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use meticulous::OptionExt as _;
use thiserror::Error;

use crate::{
    DecimalDigits, DecimalWidth,
    unscaled::{Aligned, Alignment, Bound, Integer, Unscaled},
};

/// How many more digits after the point a quotient has than its dividend.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Arrow's decimal division gives a quotient four digits after the point more than \
                  its dividend, which the Expression Functions chapter adopts"
    )
)]
const QUOTIENT_SCALE_GAIN: u8 = 4;

impl DecimalDigits {
    /// The digits of a sum or a difference: as many after the point as the operand that has more of
    /// them, and one more before it than the operand that has more of those.
    pub fn of_sum(left: Self, right: Self) -> Self {
        let scale = left.scale.max(right.scale);
        let whole = left.whole_digits().max(right.whole_digits());
        Self::of_result(left, right, total(total(scale, whole), 1), scale)
    }

    /// The digits of a product: as many after the point as both operands have together, and one
    /// more in total than both have together. A product with more digits after the point than any
    /// result over its operands holds is refused.
    pub fn of_product(left: Self, right: Self) -> Result<Self, ProductRefusal> {
        let scale = total(left.scale, right.scale);
        let limit = Self::limit_of_result(left, right);
        if scale > limit {
            return Err(ProductRefusal::TooManyDigitsAfterPoint { scale, limit });
        }
        let precision = total(total(left.precision, right.precision), 1);
        Ok(Self::of_result(left, right, precision, scale))
    }

    /// The digits of a quotient: four more after the point than the dividend has, and in total as
    /// many as the dividend has with those four and the divisor's digits after the point.
    pub fn of_quotient(dividend: Self, divisor: Self) -> Self {
        let precision = total(dividend.precision, divisor.scale);
        Self::of_result(
            dividend,
            divisor,
            total(precision, QUOTIENT_SCALE_GAIN),
            total(dividend.scale, QUOTIENT_SCALE_GAIN),
        )
    }

    /// The digits of a remainder: as many after the point as the operand that has more of them, and
    /// as many before it as the operand that has fewer of those.
    pub fn of_remainder(dividend: Self, divisor: Self) -> Self {
        let scale = dividend.scale.max(divisor.scale);
        let whole = dividend.whole_digits().min(divisor.whole_digits());
        Self::of_result(dividend, divisor, total(scale, whole), scale)
    }

    /// The digits of a result over `left` and `right` whose rule gives `precision` and `scale`,
    /// each held within the most digits such a result has.
    fn of_result(left: Self, right: Self, precision: u8, scale: u8) -> Self {
        let limit = Self::limit_of_result(left, right);
        Self {
            precision: precision.min(limit),
            scale: scale.min(limit),
        }
    }

    /// The most digits a result over `left` and `right` has: as many as 128 bits hold while both
    /// are stored in 128 bits, and the most a decimal holds otherwise.
    const fn limit_of_result(left: Self, right: Self) -> u8 {
        match (left.width(), right.width()) {
            (DecimalWidth::Bits128, DecimalWidth::Bits128) => Self::MAX_PRECISION_IN_128_BITS,
            (DecimalWidth::Bits256, _) | (_, DecimalWidth::Bits256) => Self::MAX_PRECISION,
        }
    }
}

/// How many digits two counts of them come to.
fn total(count: u8, other: u8) -> u8 {
    count.checked_add(other).assured(
        "a rule adds up at most the digits of two decimals, 76 each, and the four a quotient gains",
    )
}

/// Why no decimal holds the product of two decimals of some digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "naming the digits of a product is a pure check that refuses two operands with \
                  the bound their product leaves"
    )
)]
pub enum ProductRefusal {
    /// The product has as many digits after the point as both operands together, and rounding it to
    /// fewer is for its author to say.
    #[error(
        "the product has {scale} digits after the point, and a result of these operands holds at \
         most {limit}"
    )]
    TooManyDigitsAfterPoint { scale: u8, limit: u8 },
}

/// Adds and subtracts values of two decimals' digits.
#[derive(Debug, Clone, Copy)]
pub struct Addition<N: Unscaled> {
    alignment: Option<Alignment<N>>,
    wider_alignment: Option<Alignment<N::Wider>>,
    result: Bound<N>,
}

impl<N: Unscaled> Addition<N> {
    pub fn new(left: DecimalDigits, right: DecimalDigits) -> Self {
        Self {
            alignment: Alignment::new(left.scale, right.scale),
            wider_alignment: Alignment::new(left.scale, right.scale),
            result: Bound::of(DecimalDigits::of_sum(left, right)),
        }
    }

    /// `left + right`, or `None` where the sum has more digits than its result.
    #[inline]
    pub fn sum(&self, left: N, right: N) -> Option<N> {
        if let Some(alignment) = self.alignment
            && let Some(aligned) = alignment.align(left, right)
            && let Some(sum) = aligned.left.plus(aligned.right)
        {
            return self.result.admit(sum);
        }
        self.wider_sum(left, right)
    }

    /// `left - right`, or `None` where the difference has more digits than its result.
    #[inline]
    pub fn difference(&self, left: N, right: N) -> Option<N> {
        self.sum(left, right.negated())
    }

    /// The sum of two values one of which `N` does not hold at the larger scale. The other may
    /// still bring the sum back within the digits of the result.
    #[inline(never)]
    fn wider_sum(&self, left: N, right: N) -> Option<N> {
        let Aligned { left, right } = self
            .wider_alignment?
            .align(left.widened(), right.widened())?;
        self.result.admit(N::narrowed(left.plus(right)?)?)
    }
}

/// Multiplies values of two decimals' digits.
///
/// It needs no wider integer: a product that `N` does not hold has more digits than any result `N`
/// stores.
#[derive(Debug, Clone, Copy)]
pub struct Multiplication<N> {
    result: Bound<N>,
}

impl<N: Unscaled> Multiplication<N> {
    pub fn new(left: DecimalDigits, right: DecimalDigits) -> Result<Self, ProductRefusal> {
        let result = Bound::of(DecimalDigits::of_product(left, right)?);
        Ok(Self { result })
    }

    /// `left * right`, or `None` where the product has more digits than its result.
    #[inline]
    pub fn product(&self, left: N, right: N) -> Option<N> {
        self.result.admit(left.times(right)?)
    }
}

/// Divides values of one decimal's digits by values of another's.
///
/// The dividend first moves to as many digits after the point as the quotient and the divisor have
/// together, so dividing it by the divisor counts units of the quotient's last digit. A dividend
/// that not even the wider integer holds then, divided by a divisor `N` stores, gives a quotient of
/// more digits than any result `N` stores.
#[derive(Debug, Clone, Copy)]
pub struct Division<N: Unscaled> {
    factor: Option<N>,
    wider_factor: Option<N::Wider>,
    result: Bound<N>,
}

impl<N: Unscaled> Division<N> {
    pub fn new(dividend: DecimalDigits, divisor: DecimalDigits) -> Self {
        let result = DecimalDigits::of_quotient(dividend, divisor);
        let gained = result
            .scale
            .checked_sub(dividend.scale)
            .assured("a quotient has at least as many digits after the point as its dividend");
        let shift = total(gained, divisor.scale);
        Self {
            factor: N::power_of_ten(shift),
            wider_factor: N::Wider::power_of_ten(shift),
            result: Bound::of(result),
        }
    }

    /// `dividend / divisor`, cut after the last digit of the result, or `None` where the quotient
    /// has more digits than its result or the divisor is zero.
    #[inline]
    pub fn quotient(&self, dividend: N, divisor: N) -> Option<N> {
        if let Some(factor) = self.factor
            && let Some(moved) = dividend.times(factor)
        {
            return self.result.admit(moved.divided_by(divisor)?.whole);
        }
        self.wider_quotient(dividend, divisor)
    }

    #[inline(never)]
    fn wider_quotient(&self, dividend: N, divisor: N) -> Option<N> {
        let moved = dividend.widened().times(self.wider_factor?)?;
        let quotient = moved.divided_by(divisor.widened())?;
        self.result.admit(N::narrowed(quotient.whole)?)
    }
}

/// Takes the remainders of values of one decimal's digits by values of another's.
///
/// A remainder is closer to zero than its divisor and no farther from it than its dividend, so it
/// always fits the digits of its result.
#[derive(Debug, Clone, Copy)]
pub struct Remainder<N: Unscaled> {
    alignment: Option<Alignment<N>>,
    wider_alignment: Option<Alignment<N::Wider>>,
}

impl<N: Unscaled> Remainder<N> {
    pub fn new(dividend: DecimalDigits, divisor: DecimalDigits) -> Self {
        Self {
            alignment: Alignment::new(dividend.scale, divisor.scale),
            wider_alignment: Alignment::new(dividend.scale, divisor.scale),
        }
    }

    /// `dividend % divisor`, which has the sign of the dividend, or `None` where the divisor is
    /// zero.
    #[inline]
    pub fn remainder(&self, dividend: N, divisor: N) -> Option<N> {
        if let Some(alignment) = self.alignment
            && let Some(aligned) = alignment.align(dividend, divisor)
        {
            return Some(aligned.left.divided_by(aligned.right)?.remainder);
        }
        self.wider_remainder(dividend, divisor)
    }

    #[inline(never)]
    fn wider_remainder(&self, dividend: N, divisor: N) -> Option<N> {
        let Aligned { left, right } = self
            .wider_alignment?
            .align(dividend.widened(), divisor.widened())?;
        N::narrowed(left.divided_by(right)?.remainder)
    }
}
