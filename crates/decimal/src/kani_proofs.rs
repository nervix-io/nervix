//! Full-width proofs of the digits a decimal value holds.
//!
//! A value from outside Nervix, such as a client's Arrow column, a peer's stream or a restored
//! archive, becomes a [`DecimalValue`] only through [`DecimalValue::new`], which admits it when its
//! unscaled integer holds no more digits than its precision. Admitting one more digit would let a
//! `DECIMAL<p, s>` hold a number its type does not, so the proof checks the decision for every
//! 256-bit unscaled integer, every precision and every scale, against the powers of ten written out
//! beside it rather than the tables the decision reads.

use arrow_buffer::i256;

use super::{
    DecimalDigits, DecimalValue, FixedPointBounds, FixedPointScale, FixedPointScaleRefusal,
    FixedPointWriteRefusal, RescaleRefusal, powers_of_ten::POWERS_OF_TEN,
};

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

#[kani::proof]
fn fixed_point_scale_accepts_exactly_zero_through_max_precision() {
    let raw: u64 = kani::any();
    kani::cover!(raw == 0, "scale zero");
    kani::cover!(
        raw == u64::from(FixedPointScale::MAX_SCALE),
        "maximum allowed scale 76"
    );
    kani::cover!(
        raw == u64::from(FixedPointScale::MAX_SCALE) + 1,
        "first rejected scale 77"
    );
    kani::cover!(raw == u64::MAX, "u64::MAX");

    match FixedPointScale::new(raw) {
        Ok(scale) => {
            assert!(raw <= u64::from(DecimalDigits::MAX_PRECISION));
            assert!(u64::from(scale.scale()) == raw);
        }
        Err(FixedPointScaleRefusal::Scale { scale }) => {
            assert!(raw > u64::from(DecimalDigits::MAX_PRECISION));
            assert!(scale == raw);
        }
    }
}

/// Proves exact fixed-point decoding across zero, both signs, scales above/equal/below internal
/// scale, trailing-zero reduction, lost fractional digits, and precision overflow for `DECIMAL<6, 2>`.
#[kani::proof]
fn fixed_point_read_scales_and_checks_precision_exactly() {
    let raw: i32 = kani::any();
    let wire_scale_raw: u8 = kani::any();
    kani::assume(wire_scale_raw <= 4);

    let Ok(wire_scale) = FixedPointScale::new(u64::from(wire_scale_raw)) else {
        panic!("wire scale 0..=4 is valid");
    };
    let Ok(digits) = DecimalDigits::new(6, 2) else {
        panic!("DECIMAL<6, 2> is valid");
    };

    let result = DecimalValue::from_fixed_point(i128::from(raw), wire_scale, digits);
    let raw_i64 = i64::from(raw);
    let bound: i64 = 1_000_000;

    // Avoid a second symbolic division in the specification by letting the solver supply the
    // quotient and remainder for scales finer than 2.
    let expected = match wire_scale_raw {
        0 => {
            let scaled = raw_i64 * 100;
            if scaled > -bound && scaled < bound {
                Ok(scaled)
            } else {
                Err(RescaleRefusal::TooManyDigits { precision: 6 })
            }
        }
        1 => {
            let scaled = raw_i64 * 10;
            if scaled > -bound && scaled < bound {
                Ok(scaled)
            } else {
                Err(RescaleRefusal::TooManyDigits { precision: 6 })
            }
        }
        2 => {
            if raw_i64 > -bound && raw_i64 < bound {
                Ok(raw_i64)
            } else {
                Err(RescaleRefusal::TooManyDigits { precision: 6 })
            }
        }
        3 | 4 => {
            let step: i64 = if wire_scale_raw == 3 { 10 } else { 100 };
            let quotient: i64 = kani::any();
            let remainder: i64 = kani::any();
            kani::assume(quotient >= i64::from(i32::MIN) && quotient <= i64::from(i32::MAX));
            kani::assume(-step < remainder && remainder < step);
            kani::assume(remainder == 0 || (remainder > 0) == (raw_i64 > 0));
            kani::assume(quotient * step + remainder == raw_i64);
            if remainder != 0 {
                Err(RescaleRefusal::LostDigit { scale: 2 })
            } else if quotient > -bound && quotient < bound {
                Ok(quotient)
            } else {
                Err(RescaleRefusal::TooManyDigits { precision: 6 })
            }
        }
        _ => unreachable!(),
    };

    kani::cover!(
        wire_scale_raw == 1 && raw == 2307 && result.is_ok(),
        "voltage example 2307 at scale 1"
    );
    kani::cover!(
        wire_scale_raw == 1 && raw == -2307 && result.is_ok(),
        "negative scaled integer"
    );
    kani::cover!(raw == 0 && result.is_ok(), "zero value");
    kani::cover!(
        wire_scale_raw == 3 && raw == 23070 && result.is_ok(),
        "trailing-zero reduction from scale 3 to scale 2"
    );
    kani::cover!(
        wire_scale_raw == 3 && matches!(result, Err(RescaleRefusal::LostDigit { scale: 2 })),
        "lost nonzero fractional digit"
    );
    kani::cover!(
        wire_scale_raw == 1
            && matches!(result, Err(RescaleRefusal::TooManyDigits { precision: 6 })),
        "precision overflow"
    );

    match (result, expected) {
        (Ok(value), Ok(expected_unscaled)) => {
            assert!(value.unscaled() == i256::from_i128(i128::from(expected_unscaled)));
            assert!(value.digits() == digits);
        }
        (Err(actual_err), Err(expected_err)) => assert!(actual_err == expected_err),
        _ => panic!("fixed-point read disagreed with exact arithmetic reference"),
    }
}

/// Proves exact fixed-point encoding across both decimal storage widths (128-bit `DECIMAL<6, 2>`
/// and 256-bit `DECIMAL<40, 2>`), signs, lost-digit rejection, and target integer range
/// enforcement (including 256-bit values overflowing 128-bit bounds).
#[kani::proof]
#[kani::unwind(1)]
fn fixed_point_write_scales_and_enforces_target_bounds() {
    let wide_width: bool = kani::any();
    let wire_scale_raw: u8 = kani::any();
    kani::assume(wire_scale_raw <= 3);
    let Ok(wire_scale) = FixedPointScale::new(u64::from(wire_scale_raw)) else {
        panic!("wire scale 0..=3 is valid");
    };
    let bounds = FixedPointBounds::new(-100_000, 100_000);

    let (digits, unscaled, exact_i32) = if wide_width {
        let Ok(digits) = DecimalDigits::new(40, 2) else {
            panic!("DECIMAL<40, 2> is valid");
        };
        let huge: bool = kani::any();
        if huge {
            // 10^39 fits DECIMAL<40, 2> (256-bit width) and overflows i128; checked at
            // wire_scale >= 2 where no 256-bit division loop is entered.
            kani::assume(wire_scale_raw >= 2);
            let neg: bool = kani::any();
            let base = POWERS_OF_TEN[39];
            let unscaled = if neg { base.wrapping_neg() } else { base };
            (digits, unscaled, None)
        } else {
            let small: i32 = kani::any();
            (digits, i256::from_i128(i128::from(small)), Some(small))
        }
    } else {
        let Ok(digits) = DecimalDigits::new(6, 2) else {
            panic!("DECIMAL<6, 2> is valid");
        };
        let small: i32 = kani::any();
        kani::assume(small > -1_000_000 && small < 1_000_000);
        (digits, i256::from_i128(i128::from(small)), Some(small))
    };

    let Ok(decimal) = DecimalValue::new(unscaled, digits) else {
        panic!("chosen unscaled value fits its declared precision");
    };
    let written = decimal.to_fixed_point(wire_scale, bounds);

    // Independent integer reference without a second symbolic division.
    let expected: Result<i128, FixedPointWriteRefusal> = match exact_i32 {
        None => Err(FixedPointWriteRefusal::OutOfRange),
        Some(exact) => {
            let exact_i64 = i64::from(exact);
            match wire_scale_raw {
                0 | 1 => {
                    let step: i64 = if wire_scale_raw == 1 { 10 } else { 100 };
                    let quotient: i64 = kani::any();
                    let remainder: i64 = kani::any();
                    kani::assume(
                        quotient >= i64::from(i32::MIN) && quotient <= i64::from(i32::MAX),
                    );
                    kani::assume(-step < remainder && remainder < step);
                    kani::assume(remainder == 0 || (remainder > 0) == (exact_i64 > 0));
                    kani::assume(quotient * step + remainder == exact_i64);
                    if remainder != 0 {
                        Err(FixedPointWriteRefusal::LostDigit {
                            scale: wire_scale_raw,
                        })
                    } else if bounds.contains(i128::from(quotient)) {
                        Ok(i128::from(quotient))
                    } else {
                        Err(FixedPointWriteRefusal::OutOfRange)
                    }
                }
                2 => {
                    if bounds.contains(i128::from(exact_i64)) {
                        Ok(i128::from(exact_i64))
                    } else {
                        Err(FixedPointWriteRefusal::OutOfRange)
                    }
                }
                3 => {
                    let scaled = i128::from(exact_i64) * 10;
                    if bounds.contains(scaled) {
                        Ok(scaled)
                    } else {
                        Err(FixedPointWriteRefusal::OutOfRange)
                    }
                }
                _ => unreachable!(),
            }
        }
    };

    kani::cover!(
        !wide_width && wire_scale_raw == 1 && exact_i32 == Some(23070) && written == Ok(2307),
        "128-bit voltage round trip 230.70 -> 2307"
    );
    kani::cover!(
        wide_width && wire_scale_raw == 1 && exact_i32 == Some(-23070) && written == Ok(-2307),
        "256-bit negative round trip -230.70 -> -2307"
    );
    kani::cover!(
        unscaled == i256::ZERO && written == Ok(0),
        "zero round trip"
    );
    kani::cover!(
        wire_scale_raw == 1 && written == Err(FixedPointWriteRefusal::LostDigit { scale: 1 }),
        "lost nonzero fractional digit on write"
    );
    kani::cover!(
        wide_width && exact_i32.is_none() && written == Err(FixedPointWriteRefusal::OutOfRange),
        "256-bit decimal overflows i128 and target range"
    );
    kani::cover!(
        exact_i32 == Some(100_001)
            && wire_scale_raw == 2
            && written == Err(FixedPointWriteRefusal::OutOfRange),
        "value just past target upper bound is refused"
    );

    assert!(written == expected);
}
