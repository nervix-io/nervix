//! The integers unscaled values are stored in and calculated with.
//!
//! Layer: primitives.
//!
//! - **Owns.** The integer operations every decimal calculation rests on, alike over the 128-bit
//!   integer that stores up to 38 digits, the 256-bit one that stores up to 76 and the 512-bit one
//!   a calculation over 256 bits continues in; ten to a power, the greatest value of a number of
//!   digits, and whether a value is within it; and what brings two values of different scales to the
//!   larger one.
//! - **Depends on.** Arrow's 256-bit integer, its tables of the greatest value of each number of
//!   digits, and bnum's 512-bit integer.
//! - **Must not know.** Which operation a caller calculates, or anything in Nervix.
//!
//! An operation whose result its integer does not hold answers `None`. Nothing here panics, because
//! a null lane of a column holds any bits at all, and a calculation over them has to end as well.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use std::{cmp::Ordering, fmt};

use arrow_buffer::i256;
use arrow_data::decimal::{MAX_DECIMAL128_FOR_EACH_PRECISION, MAX_DECIMAL256_FOR_EACH_PRECISION};
use bnum::types::I512;

use crate::DecimalDigits;

/// What dividing one integer by another gives: how many times the divisor goes into the dividend,
/// cut toward zero, and what is left, which has the sign of the dividend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quotient<N> {
    pub(crate) whole: N,
    pub(crate) remainder: N,
}

/// An integer decimals are calculated with. Every operation answers `None` where the integer does
/// not hold its result.
pub trait Integer: Copy + Ord + fmt::Debug {
    const ZERO: Self;
    const ONE: Self;

    fn plus(self, other: Self) -> Option<Self>;

    fn minus(self, other: Self) -> Option<Self>;

    fn times(self, other: Self) -> Option<Self>;

    /// `None` for a divisor of zero as well.
    fn divided_by(self, divisor: Self) -> Option<Quotient<Self>>;

    /// Ten to the power `exponent`.
    fn power_of_ten(exponent: u8) -> Option<Self>;
}

/// An integer unscaled values are stored in: `i128` for up to 38 digits and `i256` for up to 76. No
/// other type implements it.
pub trait Unscaled: Integer {
    /// The integer a calculation continues in where one of its steps does not fit this one.
    type Wider: Integer;

    fn widened(self) -> Self::Wider;

    /// The number `wider` holds, or `None` where this integer does not hold it.
    fn narrowed(wider: Self::Wider) -> Option<Self>;

    /// The number of the opposite sign. The least integer, which no decimal holds, is its own.
    fn negated(self) -> Self;

    /// The distance from zero. The least integer, which no decimal holds, is its own.
    fn magnitude(self) -> Self;

    fn is_odd(self) -> bool;

    /// The greatest value of `digits` digits, or of as many as this integer stores where that is
    /// fewer.
    fn greatest(digits: u8) -> Self;

    /// Whether the value is no farther from zero than `greatest`, which is not negative.
    fn is_within(self, greatest: Self) -> bool;
}

impl Integer for i128 {
    const ZERO: Self = 0;
    const ONE: Self = 1;

    #[inline]
    fn plus(self, other: Self) -> Option<Self> {
        self.checked_add(other)
    }

    #[inline]
    fn minus(self, other: Self) -> Option<Self> {
        self.checked_sub(other)
    }

    #[inline]
    fn times(self, other: Self) -> Option<Self> {
        self.checked_mul(other)
    }

    #[inline]
    fn divided_by(self, divisor: Self) -> Option<Quotient<Self>> {
        // The compiler takes both from one division.
        Some(Quotient {
            whole: self.checked_div(divisor)?,
            remainder: self.checked_rem(divisor)?,
        })
    }

    #[inline]
    fn power_of_ten(exponent: u8) -> Option<Self> {
        MAX_DECIMAL128_FOR_EACH_PRECISION
            .get(usize::from(exponent))?
            .checked_add(1)
    }
}

impl Unscaled for i128 {
    type Wider = i256;

    #[inline]
    fn widened(self) -> i256 {
        i256::from_i128(self)
    }

    #[inline]
    fn narrowed(wider: i256) -> Option<Self> {
        wider.to_i128()
    }

    #[inline]
    fn negated(self) -> Self {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::clamped_arithmetic,
                reason = "only the least integer wraps, to itself: no decimal holds it, and the \
                          bits of a null row that do must not fail the rows beside it"
            )
        )]
        let opposite = self.wrapping_neg();
        opposite
    }

    #[inline]
    fn magnitude(self) -> Self {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::clamped_arithmetic,
                reason = "only the least integer wraps, to itself: no decimal holds it, and the \
                          bits of a null row that do must not fail the rows beside it"
            )
        )]
        let distance = self.wrapping_abs();
        distance
    }

    #[inline]
    fn is_odd(self) -> bool {
        self & 1 == 1
    }

    fn greatest(digits: u8) -> Self {
        let [.., most] = MAX_DECIMAL128_FOR_EACH_PRECISION;
        match MAX_DECIMAL128_FOR_EACH_PRECISION.get(usize::from(digits)) {
            Some(greatest) => *greatest,
            None => most,
        }
    }

    #[inline]
    fn is_within(self, greatest: Self) -> bool {
        self.unsigned_abs() <= greatest.unsigned_abs()
    }
}

/// Most values of a wide decimal are amounts that 128 bits hold, and multiplying and dividing them
/// there takes a fraction of the time 256 bits take, so both are tried in 128 bits first.
impl Integer for i256 {
    const ZERO: Self = i256::ZERO;
    const ONE: Self = i256::ONE;

    #[inline]
    fn plus(self, other: Self) -> Option<Self> {
        self.checked_add(other)
    }

    #[inline]
    fn minus(self, other: Self) -> Option<Self> {
        self.checked_sub(other)
    }

    #[inline]
    fn times(self, other: Self) -> Option<Self> {
        if let (Some(left), Some(right)) = (self.to_i128(), other.to_i128())
            && let Some(product) = left.times(right)
        {
            return Some(i256::from_i128(product));
        }
        product_in_256_bits(self, other)
    }

    #[inline]
    fn divided_by(self, divisor: Self) -> Option<Quotient<Self>> {
        if let (Some(dividend), Some(divisor)) = (self.to_i128(), divisor.to_i128())
            && let Some(quotient) = dividend.divided_by(divisor)
        {
            return Some(Quotient {
                whole: i256::from_i128(quotient.whole),
                remainder: i256::from_i128(quotient.remainder),
            });
        }
        quotient_in_256_bits(self, divisor)
    }

    #[inline]
    fn power_of_ten(exponent: u8) -> Option<Self> {
        MAX_DECIMAL256_FOR_EACH_PRECISION
            .get(usize::from(exponent))?
            .checked_add(i256::ONE)
    }
}

/// Kept out of line, so that a lane whose product fits 128 bits compiles to a few instructions.
#[inline(never)]
fn product_in_256_bits(left: i256, right: i256) -> Option<i256> {
    left.checked_mul(right)
}

/// Kept out of line, as [`product_in_256_bits`] is.
#[inline(never)]
fn quotient_in_256_bits(dividend: i256, divisor: i256) -> Option<Quotient<i256>> {
    let whole = dividend.checked_div(divisor)?;
    // Taken from the quotient modulo two to the 256th rather than by a second division. The
    // remainder is closer to zero than the divisor, so the integer it is modulo that power is it.
    let remainder = dividend.wrapping_sub(whole.wrapping_mul(divisor));
    Some(Quotient { whole, remainder })
}

impl Unscaled for i256 {
    type Wider = I512;

    fn widened(self) -> I512 {
        let (low, high) = self.to_parts();
        (I512::from(high) << u128::BITS) | I512::from(low)
    }

    fn narrowed(wider: I512) -> Option<Self> {
        let high = i128::try_from(wider >> u128::BITS).ok()?;
        let low = u128::try_from(wider & I512::from(u128::MAX)).ok()?;
        Some(i256::from_parts(low, high))
    }

    #[inline]
    fn negated(self) -> Self {
        self.wrapping_neg()
    }

    #[inline]
    fn magnitude(self) -> Self {
        self.wrapping_abs()
    }

    #[inline]
    fn is_odd(self) -> bool {
        let (low, _) = self.to_parts();
        low & 1 == 1
    }

    fn greatest(digits: u8) -> Self {
        let [.., most] = MAX_DECIMAL256_FOR_EACH_PRECISION;
        match MAX_DECIMAL256_FOR_EACH_PRECISION.get(usize::from(digits)) {
            Some(greatest) => *greatest,
            None => most,
        }
    }

    #[inline]
    fn is_within(self, greatest: Self) -> bool {
        // Compared as unsigned halves, where the least integer is the farthest from zero.
        let (low, high) = self.wrapping_abs().to_parts();
        let (greatest_low, greatest_high) = greatest.to_parts();
        let high = high.cast_unsigned();
        let greatest_high = greatest_high.cast_unsigned();
        high < greatest_high || (high == greatest_high && low <= greatest_low)
    }
}

impl Integer for I512 {
    const ZERO: Self = I512::ZERO;
    const ONE: Self = I512::ONE;

    fn plus(self, other: Self) -> Option<Self> {
        self.checked_add(other)
    }

    fn minus(self, other: Self) -> Option<Self> {
        self.checked_sub(other)
    }

    fn times(self, other: Self) -> Option<Self> {
        self.checked_mul(other)
    }

    fn divided_by(self, divisor: Self) -> Option<Quotient<Self>> {
        let whole = self.checked_div(divisor)?;
        // Taken modulo two to the 512th, as the 256-bit remainder is taken modulo its own power.
        let remainder = self.wrapping_sub(whole.wrapping_mul(divisor));
        Some(Quotient { whole, remainder })
    }

    fn power_of_ten(exponent: u8) -> Option<Self> {
        I512::TEN.checked_pow(u32::from(exponent))
    }
}

/// The values of a number of digits, one of which every result has to be.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Bound<N> {
    greatest: N,
}

impl<N: Unscaled> Bound<N> {
    /// The values of `digits`, or of as many digits as `N` stores where that is fewer.
    pub(crate) fn of(digits: DecimalDigits) -> Self {
        Self {
            greatest: N::greatest(digits.precision()),
        }
    }

    /// `value`, or `None` where it has more digits.
    #[inline]
    pub(crate) fn admit(self, value: N) -> Option<N> {
        value.is_within(self.greatest).then_some(value)
    }
}

/// What brings two unscaled values of different scales to the larger one.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Alignment<N> {
    /// Both count units of the same digit after the point.
    Shared,
    /// The left value has fewer digits after the point, and `factor` moves it to the right's scale.
    LeftMoves { factor: N },
    /// The right value has fewer digits after the point, and `factor` moves it to the left's scale.
    RightMoves { factor: N },
}

impl<N: Integer> Alignment<N> {
    /// What aligns values of `left_scale` with values of `right_scale`, or `None` where `N` does not
    /// hold the factor.
    pub(crate) fn new(left_scale: u8, right_scale: u8) -> Option<Self> {
        let factor = N::power_of_ten(left_scale.abs_diff(right_scale))?;
        Some(match left_scale.cmp(&right_scale) {
            Ordering::Equal => Self::Shared,
            Ordering::Less => Self::LeftMoves { factor },
            Ordering::Greater => Self::RightMoves { factor },
        })
    }

    /// Both values at the larger scale, or `None` where `N` does not hold the one that moves.
    #[inline]
    pub(crate) fn align(self, left: N, right: N) -> Option<Aligned<N>> {
        Some(match self {
            Self::Shared => Aligned { left, right },
            Self::LeftMoves { factor } => Aligned {
                left: left.times(factor)?,
                right,
            },
            Self::RightMoves { factor } => Aligned {
                left,
                right: right.times(factor)?,
            },
        })
    }
}

/// Two unscaled values that count units of the same digit after the point.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Aligned<N> {
    pub(crate) left: N,
    pub(crate) right: N,
}
