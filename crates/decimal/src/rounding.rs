//! Rounding a decimal to fewer digits after the point, and its sign.
//!
//! Layer: primitives.
//!
//! - **Owns.** The five rules by which a value between two multiples of a power of ten goes to one
//!   of them; the rounded value in the digits it had, and in other digits; the sign of a value in
//!   the value's own digits; and the absence of each where its digits do not hold it.
//! - **Depends on.** The digits, the value and the integers of this crate.
//! - **Must not know.** The functions or statements that round, how an absent result is reported, or
//!   anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

#[cfg(kani)]
mod kani_proofs;

use std::cmp::Ordering;

use meticulous::OptionExt as _;

use crate::{
    DecimalDigits, DecimalValue, ValueRefusal, power_of_ten,
    unscaled::{Bound, Integer, Quotient, Unscaled},
};

/// Which of the two multiples a value lies between it is rounded to. A value that is a multiple
/// itself stays as it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundingRule {
    /// To the greater one.
    Up,
    /// To the lesser one.
    Down,
    /// To the one closer to zero.
    TowardZero,
    /// To the nearer one, and from exactly halfway to the one farther from zero.
    HalfAwayFromZero,
    /// To the nearer one, and from exactly halfway to the one whose last digit is even.
    HalfToEven,
}

impl RoundingRule {
    /// Whether a value goes to the multiple of `step` farther from zero, where `quotient` is what
    /// dividing it by `step` gives.
    #[inline]
    fn goes_farther_from_zero<N: Unscaled>(self, quotient: Quotient<N>, step: N) -> bool {
        match self {
            Self::Up => quotient.remainder > N::ZERO,
            Self::Down => quotient.remainder < N::ZERO,
            Self::TowardZero => false,
            Self::HalfAwayFromZero => {
                position_between_multiples(quotient.remainder, step) != Ordering::Less
            }
            Self::HalfToEven => match position_between_multiples(quotient.remainder, step) {
                Ordering::Less => false,
                Ordering::Equal => quotient.whole.is_odd(),
                Ordering::Greater => true,
            },
        }
    }

    /// How many times `step` goes into `value`, rounded to a whole number by this rule.
    fn steps<N: Unscaled>(self, value: N, step: N) -> Option<N> {
        let quotient = value.divided_by(step)?;
        if !self.goes_farther_from_zero(quotient, step) {
            return Some(quotient.whole);
        }
        if value < N::ZERO {
            quotient.whole.minus(N::ONE)
        } else {
            quotient.whole.plus(N::ONE)
        }
    }
}

/// Where a value lies between the multiple of `step` closer to zero, which it is `remainder` away
/// from, and the farther one: less than, exactly or more than halfway.
#[inline]
fn position_between_multiples<N: Unscaled>(remainder: N, step: N) -> Ordering {
    // Compared with the distance that is left, since twice the remainder may not fit.
    let distance = remainder.magnitude();
    match step.minus(distance) {
        Some(left) => distance.cmp(&left),
        None => Ordering::Greater,
    }
}

/// Rounds values of some digits to a number of digits after the point, prepared once for every value
/// it rounds.
///
/// A rounded value keeps the digits its value is declared with: `2.345` rounded to two digits after
/// the point is `2.350` where the value has three.
#[derive(Debug, Clone, Copy)]
pub struct Rounding<N> {
    kept: Kept<N>,
    result: Bound<N>,
}

/// Which values a rounding leaves as they are, counted in units of the last digit.
#[derive(Debug, Clone, Copy)]
enum Kept<N> {
    /// All of them: the rounding keeps at least as many digits after the point as they have.
    Every,
    /// The multiples of `step`, a power of ten.
    MultiplesOf { step: N },
    /// Zero alone: the values are less than half of the power of ten they are rounded to a multiple
    /// of, which `N` does not hold.
    Zero,
}

impl<N: Unscaled> Rounding<N> {
    /// Rounds values of `digits`, which `N` stores, to `kept` digits after the point, or for a
    /// negative `kept` to a multiple of ten to the power `-kept`.
    pub fn new(digits: DecimalDigits, kept: i16) -> Self {
        let dropped = i32::from(digits.scale)
            .checked_sub(i32::from(kept))
            .assured("a scale of at most 76 less a 16-bit count is far inside 32 bits");
        let kept = if dropped <= 0 {
            Kept::Every
        } else if let Ok(dropped) = u8::try_from(dropped)
            && let Some(step) = N::power_of_ten(dropped)
        {
            Kept::MultiplesOf { step }
        } else {
            Kept::Zero
        };
        Self {
            kept,
            result: Bound::of(digits),
        }
    }

    /// `value` rounded by `rule`, or `None` where the rounded value has more digits than `value` is
    /// declared with.
    #[inline]
    pub fn round(&self, value: N, rule: RoundingRule) -> Option<N> {
        let step = match self.kept {
            Kept::Every => return Some(value),
            Kept::MultiplesOf { step } => step,
            Kept::Zero => {
                let stays_at_zero = match rule {
                    RoundingRule::Up => value <= N::ZERO,
                    RoundingRule::Down => value >= N::ZERO,
                    RoundingRule::TowardZero
                    | RoundingRule::HalfAwayFromZero
                    | RoundingRule::HalfToEven => true,
                };
                return stays_at_zero.then_some(N::ZERO);
            }
        };
        let quotient = value.divided_by(step)?;
        let closer_to_zero = value.minus(quotient.remainder)?;
        if !rule.goes_farther_from_zero(quotient, step) {
            return Some(closer_to_zero);
        }
        let farther_from_zero = if value < N::ZERO {
            closer_to_zero.minus(step)
        } else {
            closer_to_zero.plus(step)
        };
        self.result.admit(farther_from_zero?)
    }
}

impl DecimalValue {
    /// The number in `digits`, rounded by `rule` where they hold fewer digits after the point, or a
    /// refusal when the rounded number does not fit them.
    pub fn rescale_rounded(
        self,
        digits: DecimalDigits,
        rule: RoundingRule,
    ) -> Result<Self, ValueRefusal> {
        let step = power_of_ten(digits.scale.abs_diff(self.digits.scale));
        let unscaled = if digits.scale < self.digits.scale {
            rule.steps(self.unscaled, step)
        } else {
            self.unscaled.times(step)
        };
        match unscaled {
            Some(unscaled) => Self::new(unscaled, digits),
            None => Err(ValueRefusal::TooManyDigits {
                precision: digits.precision,
            }),
        }
    }
}

/// Gives the signs of values of some digits, each in those digits: `1.00`, `0.00` or `-1.00` where
/// two come after the point.
#[derive(Debug, Clone, Copy)]
pub struct Signs<N> {
    /// One, or `None` where every digit comes after the point and one does not fit.
    one: Option<N>,
}

impl<N: Unscaled> Signs<N> {
    pub fn new(digits: DecimalDigits) -> Self {
        let one = if digits.scale < digits.precision {
            N::power_of_ten(digits.scale)
        } else {
            None
        };
        Self { one }
    }

    /// The sign of `value`, or `None` where `value` is not zero and its digits do not hold one.
    #[inline]
    pub fn sign(&self, value: N) -> Option<N> {
        match value.cmp(&N::ZERO) {
            Ordering::Less => Some(self.one?.negated()),
            Ordering::Equal => Some(N::ZERO),
            Ordering::Greater => self.one,
        }
    }
}
