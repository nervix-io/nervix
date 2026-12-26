//! Proofs of the multiple a rounded value goes to.
//!
//! A value between two multiples of a power of ten is rounded to one of them, by the rule its caller
//! names. A wrong choice at a half, or one unit to either side of it, changes an amount against the
//! rule the statement wrote. The choice reads what dividing the value by the step gives, so its
//! proofs take that division for granted and check every count, every remainder and every step it
//! can meet, in both widths a value is stored in. They compare twice the remainder with the step,
//! where the choice compares the remainder with what is left of the step.
//!
//! The division itself runs in the proofs of a whole rounding and of a whole change of scale, over
//! every value of six digits. The solver finds the multiple below the value there, so nothing
//! divides to check a division.

use arrow_buffer::i256;

use super::{Kept, Rounding, RoundingRule};
use crate::{
    DecimalDigits, DecimalValue, DecimalWidth,
    powers_of_ten::POWERS_OF_TEN,
    unscaled::{Quotient, Unscaled},
};

/// A distance from zero, in unsigned halves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Distance {
    high: u128,
    low: u128,
}

impl Distance {
    const NONE: Self = Self { high: 0, low: 0 };

    fn any() -> Self {
        Self {
            high: kani::any(),
            low: kani::any(),
        }
    }

    /// Twice a distance that a signed 256-bit integer holds, which leaves the highest bit free.
    fn doubled(self) -> Self {
        Self {
            high: (self.high << 1) | (self.low >> 127),
            low: self.low << 1,
        }
    }
}

/// An integer a decimal is stored in, at a distance from zero.
trait Stored: Unscaled {
    const MAX: Self;

    /// The integer `distance` below or above zero. A distance the width does not hold is outside the
    /// domain.
    fn at(distance: Distance, below_zero: bool) -> Self;
}

impl Stored for i128 {
    const MAX: Self = i128::MAX;

    fn at(distance: Distance, below_zero: bool) -> Self {
        kani::assume(distance.high == 0 && distance.low <= i128::MAX.cast_unsigned());
        let above = distance.low.cast_signed();
        if below_zero { -above } else { above }
    }
}

impl Stored for i256 {
    const MAX: Self = i256::MAX;

    fn at(distance: Distance, below_zero: bool) -> Self {
        kani::assume(distance.high <= i128::MAX.cast_unsigned());
        let above = i256::from_parts(distance.low, distance.high.cast_signed());
        if below_zero {
            above.wrapping_neg()
        } else {
            above
        }
    }
}

fn any_rule() -> RoundingRule {
    match kani::any_where(|choice: &u8| *choice < 5) {
        0 => RoundingRule::Up,
        1 => RoundingRule::Down,
        2 => RoundingRule::TowardZero,
        3 => RoundingRule::HalfAwayFromZero,
        _ => RoundingRule::HalfToEven,
    }
}

fn check_choice<N: Stored>() {
    let count = Distance::any();
    let left_over = Distance::any();
    let step_size = Distance::any();
    kani::assume(left_over < step_size);
    let below_zero: bool = kani::any();
    let step = N::at(step_size, false);
    let quotient = Quotient {
        whole: N::at(count, below_zero),
        remainder: N::at(left_over, below_zero),
    };

    let is_multiple = left_over == Distance::NONE;
    let count_is_odd = count.low & 1 == 1;
    let twice = left_over.doubled();
    kani::cover!(
        twice == step_size && below_zero && count_is_odd,
        "a half below zero beside an odd multiple"
    );
    kani::cover!(
        twice == step_size && !below_zero && !count_is_odd,
        "a half above zero beside an even multiple"
    );
    kani::cover!(
        step == N::MAX && twice < step_size && !is_multiple,
        "less than a half of the greatest step"
    );
    kani::cover!(
        step == N::MAX && twice > step_size,
        "more than a half of the greatest step"
    );

    let rule = any_rule();
    let expected = match rule {
        RoundingRule::Up => !is_multiple && !below_zero,
        RoundingRule::Down => !is_multiple && below_zero,
        RoundingRule::TowardZero => false,
        RoundingRule::HalfAwayFromZero => twice >= step_size,
        RoundingRule::HalfToEven => twice > step_size || (twice == step_size && count_is_odd),
    };
    assert!(rule.goes_farther_from_zero(quotient, step) == expected);
}

#[kani::proof]
fn every_rule_chooses_its_multiple_in_128_bits() {
    check_choice::<i128>();
}

#[kani::proof]
fn every_rule_chooses_its_multiple_in_256_bits() {
    check_choice::<i256>();
}

fn declared(precision: u8, scale: u8) -> DecimalDigits {
    let Ok(digits) = DecimalDigits::new(u64::from(precision), u64::from(scale)) else {
        panic!("every precision from 1 to 76 with a scale up to it is declared");
    };
    digits
}

fn check_step<N: Stored>(digits: DecimalDigits, kept: i16, most: i32) {
    let dropped = i32::from(digits.scale()) - i32::from(kept);
    match Rounding::<N>::new(digits, kept).kept {
        Kept::Every => assert!(dropped <= 0),
        Kept::MultiplesOf { step } => {
            assert!(1 <= dropped && dropped <= most);
            let Ok(dropped) = usize::try_from(dropped) else {
                panic!("the number of dropped digits is positive here");
            };
            let (low, high) = POWERS_OF_TEN[dropped].to_parts();
            let power = Distance {
                high: high.cast_unsigned(),
                low,
            };
            assert!(step == N::at(power, false));
        }
        Kept::Zero => assert!(dropped > most),
    }
}

#[kani::proof]
fn a_rounding_steps_by_ten_to_the_number_of_digits_it_drops() {
    let precision: u8 = kani::any();
    kani::assume((1..=DecimalDigits::MAX_PRECISION).contains(&precision));
    let scale: u8 = kani::any();
    kani::assume(scale <= precision);
    let kept: i16 = kani::any();
    let digits = declared(precision, scale);
    let dropped = i32::from(scale) - i32::from(kept);
    let is_narrow = digits.width() == DecimalWidth::Bits128;
    kani::cover!(dropped == 0, "no digit dropped");
    kani::cover!(
        is_narrow && dropped == 38,
        "the greatest power 128 bits hold"
    );
    kani::cover!(
        is_narrow && dropped == 39,
        "the first power 128 bits do not hold"
    );
    kani::cover!(
        !is_narrow && dropped == 76,
        "the greatest power 256 bits hold"
    );
    kani::cover!(
        !is_narrow && dropped == 77,
        "the first power 256 bits do not hold"
    );
    if is_narrow {
        check_step::<i128>(digits, kept, 38);
    } else {
        check_step::<i256>(digits, kept, 76);
    }
}

/// Any value of six digits with two of them after the point, and the multiple of one hundred `rule`
/// sends it to.
struct SixDigits {
    value: i64,
    expected: i64,
    is_half: bool,
}

impl SixDigits {
    const VALUES: i64 = 1_000_000;
    const STEP: i64 = 100;

    fn any(rule: RoundingRule) -> Self {
        let value: i64 = kani::any();
        kani::assume(-Self::VALUES < value && value < Self::VALUES);
        // The greatest multiple that is not above the value.
        let count: i64 = kani::any();
        kani::assume(-Self::VALUES < count && count < Self::VALUES);
        let lesser = count * Self::STEP;
        let greater = lesser + Self::STEP;
        kani::assume(lesser <= value && value < greater);
        let from_lesser = value - lesser;
        let from_greater = greater - value;
        let is_half = from_lesser == from_greater;
        let goes_to_greater = match rule {
            _ if from_lesser == 0 => false,
            RoundingRule::Up => true,
            RoundingRule::Down => false,
            RoundingRule::TowardZero => value < 0,
            RoundingRule::HalfAwayFromZero => from_lesser > from_greater || (is_half && value > 0),
            RoundingRule::HalfToEven => from_lesser > from_greater || (is_half && count & 1 == 1),
        };
        Self {
            value,
            expected: if goes_to_greater { greater } else { lesser },
            is_half,
        }
    }
}

#[kani::proof]
fn a_value_of_six_digits_rounds_to_the_multiple_its_rule_names() {
    let rule = any_rule();
    let SixDigits {
        value,
        expected,
        is_half,
    } = SixDigits::any(rule);
    let fits = -SixDigits::VALUES < expected && expected < SixDigits::VALUES;
    kani::cover!(is_half && value < 0, "a half below zero");
    kani::cover!(is_half && value > 0, "a half above zero");
    kani::cover!(
        !fits && value < 0,
        "a multiple of one digit too many below zero"
    );
    kani::cover!(
        !fits && value > 0,
        "a multiple of one digit too many above zero"
    );
    let rounded = Rounding::<i128>::new(declared(6, 2), 0).round(i128::from(value), rule);
    assert!(rounded == fits.then_some(i128::from(expected)));
}

// A division in 256 bits has a second path, for operands that 128 bits do not hold. No value of six
// digits takes it, so the bound of one round of its loops holds.
#[kani::proof]
#[kani::unwind(1)]
fn a_number_of_six_digits_moves_to_four_by_the_rule_it_is_given() {
    let rule = any_rule();
    let SixDigits {
        value,
        expected,
        is_half,
    } = SixDigits::any(rule);
    let fits = -SixDigits::VALUES < expected && expected < SixDigits::VALUES;
    kani::cover!(is_half && value < 0, "a half below zero");
    kani::cover!(!fits && value > 0, "a number of one digit too many");
    let Ok(number) = DecimalValue::new(i256::from_i128(i128::from(value)), declared(6, 2)) else {
        panic!("the value has six digits");
    };
    match number.rescale_rounded(declared(4, 0), rule) {
        Ok(moved) => {
            let Some(units) = moved.unscaled_i128() else {
                panic!("a value of four digits fits 128 bits");
            };
            assert!(fits && units * i128::from(SixDigits::STEP) == i128::from(expected));
            assert!(moved.digits() == declared(4, 0));
        }
        Err(_) => assert!(!fits),
    }
}

#[kani::proof]
#[kani::unwind(1)]
fn a_number_of_six_digits_gains_two_after_the_point_exactly() {
    let value: i64 = kani::any();
    kani::assume(-SixDigits::VALUES < value && value < SixDigits::VALUES);
    let expected = value * SixDigits::STEP;
    let fits = -SixDigits::VALUES < expected && expected < SixDigits::VALUES;
    kani::cover!(!fits, "a number of one digit too many");
    kani::cover!(fits && value < 0, "a number below zero");
    let Ok(number) = DecimalValue::new(i256::from_i128(i128::from(value)), declared(6, 2)) else {
        panic!("the value has six digits");
    };
    match number.rescale_rounded(declared(6, 4), any_rule()) {
        Ok(moved) => assert!(fits && moved.unscaled() == i256::from_i128(i128::from(expected))),
        Err(_) => assert!(!fits),
    }
}
