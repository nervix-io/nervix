//! Full-width proofs of the digits a decimal value holds.
//!
//! A value from outside Nervix, such as a client's Arrow column, a peer's stream or a restored
//! archive, becomes a [`DecimalValue`] only through [`DecimalValue::new`], which admits it when its
//! unscaled integer holds no more digits than its precision. Admitting one more digit would let a
//! `DECIMAL<p, s>` hold a number its type does not, so the proof checks the decision for every
//! 256-bit unscaled integer, every precision and every scale, against the powers of ten written out
//! beside it rather than the tables the decision reads.

use arrow_buffer::i256;

use super::{DecimalDigits, DecimalValue, powers_of_ten::POWERS_OF_TEN};

#[kani::proof]
fn a_value_fits_its_digits_exactly_when_its_magnitude_is_below_ten_to_the_precision() {
    let unscaled = i256::from_parts(kani::any(), kani::any());
    let precision: u8 = kani::any();
    kani::assume((1..=DecimalDigits::MAX_PRECISION).contains(&precision));
    let scale: u8 = kani::any();
    kani::assume(scale <= precision);
    let bound = POWERS_OF_TEN[usize::from(precision)];
    let largest = bound.wrapping_sub(i256::ONE);
    kani::cover!(
        precision == DecimalDigits::MAX_PRECISION && unscaled == largest,
        "the largest value of 76 digits"
    );
    kani::cover!(
        precision == DecimalDigits::MAX_PRECISION && unscaled == largest.wrapping_neg(),
        "the smallest value of 76 digits"
    );
    kani::cover!(unscaled == bound, "the first value one digit too long");
    kani::cover!(unscaled == i256::MIN, "the smallest 256-bit integer");
    kani::cover!(unscaled == i256::ZERO, "zero");

    let Ok(digits) = DecimalDigits::new(u64::from(precision), u64::from(scale)) else {
        panic!("every precision from 1 to 76 with a scale up to it is declared");
    };
    let fits = unscaled > bound.wrapping_neg() && unscaled < bound;
    let admitted = DecimalValue::new(unscaled, digits);
    assert!(admitted.is_ok() == fits);
    if let Ok(value) = admitted {
        assert!(value.unscaled() == unscaled && value.digits() == digits);
    }
}
