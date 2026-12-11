//! Sequential proofs of whole-number duration writes and reads.

use super::{ReadRefusal, Rounding, Unit, UnitCount, WriteRefusal};

fn write_input<const SCALE: i64>() -> i64 {
    let nanoseconds: i64 = kani::any();
    kani::cover!(nanoseconds == i64::MIN, "smallest input");
    kani::cover!(nanoseconds == i64::MAX, "largest input");
    kani::cover!(nanoseconds == -SCALE, "negative exact multiple");
    kani::cover!(nanoseconds == SCALE, "positive exact multiple");
    nanoseconds
}

fn rounding() -> Option<Rounding> {
    match kani::any::<[bool; 2]>() {
        [false, false] => None,
        [false, true] => Some(Rounding::Ceiling),
        [true, false] => Some(Rounding::Floor),
        [true, true] => Some(Rounding::HalfAwayFromZero),
    }
}

fn check_write<const SCALE: i64>(unit: Unit, rounding: Option<Rounding>, nanoseconds: i64) {
    let count = UnitCount { unit, rounding };
    assert!(i128::from(unit.nanoseconds()) == i128::from(SCALE));

    // The write path divides by the declared scale and sends the signed quotient and
    // remainder directly to the rounding decision. Exercise that path without restricting
    // the input. Signed division bounds the quotient and remainder passed to the decision.
    let minimum_quotient = i64::MIN / SCALE;
    let maximum_quotient = i64::MAX / SCALE;
    let (quotient, remainder) = unit.split_whole(nanoseconds);
    assert!(minimum_quotient <= quotient && quotient <= maximum_quotient);
    assert!(-SCALE < remainder && remainder < SCALE);
    if let Err(refusal) = count.whole_count(nanoseconds) {
        assert!(refusal == WriteRefusal::NotWhole { unit });
        assert!(rounding.is_none());
    }

    // Choose the quotient and remainder independently so the solver can verify
    // rounding without inverting a divider. The sign restrictions and the two
    // partial intervals at the ends describe exactly the pairs division can return.
    let quotient: i64 = kani::any();
    let remainder: i64 = kani::any();
    kani::assume(minimum_quotient <= quotient && quotient <= maximum_quotient);
    kani::assume(-SCALE < remainder && remainder < SCALE);
    kani::assume(quotient >= 0 || remainder <= 0);
    kani::assume(quotient <= 0 || remainder >= 0);
    kani::assume(quotient != minimum_quotient || remainder >= i64::MIN % SCALE);
    kani::assume(quotient != maximum_quotient || remainder <= i64::MAX % SCALE);
    let actual = count.round_whole_count(quotient, remainder);
    if rounding.is_none() && remainder != 0 {
        assert!(actual == Err(WriteRefusal::NotWhole { unit }));
        return;
    }

    let Ok(whole) = actual else {
        panic!("a whole or roundable value must be written");
    };
    let scale = i128::from(SCALE);
    // The signed remainder is input - quotient * scale. Shift from that
    // multiple to the returned one, and check the signed distance in i128.
    let offset = i128::from(whole) - i128::from(quotient);
    let distance = i128::from(remainder) - offset * scale;
    match rounding {
        None => assert!(distance == 0),
        Some(Rounding::Ceiling) => assert!(-scale < distance && distance <= 0),
        Some(Rounding::Floor) => assert!(0 <= distance && distance < scale),
        Some(Rounding::HalfAwayFromZero) => {
            let twice_distance = 2 * distance;
            assert!(-scale <= twice_distance && twice_distance <= scale);
            if twice_distance == scale {
                assert!(
                    remainder < 0,
                    "rounding down at a tie requires a negative input"
                );
            }
            if twice_distance == -scale {
                assert!(
                    remainder > 0,
                    "rounding up at a tie requires a positive input"
                );
            }
        }
    }
}

fn check_coarse_write<const SCALE: i64>(unit: Unit) {
    let nanoseconds = write_input::<SCALE>();
    let rounding = rounding();
    let half_away = rounding == Some(Rounding::HalfAwayFromZero);
    kani::cover!(half_away && nanoseconds == -SCALE / 2, "negative half tie");
    kani::cover!(half_away && nanoseconds == SCALE / 2, "positive half tie");
    kani::cover!(
        rounding.is_none() && nanoseconds == -1,
        "negative fraction to refuse"
    );
    kani::cover!(
        rounding.is_none() && nanoseconds == 1,
        "positive fraction to refuse"
    );
    check_write::<SCALE>(unit, rounding, nanoseconds);
}

fn check_read<const SCALE: i128>(unit: Unit) {
    let count: i128 = kani::any();
    // Positive scale makes truncation of the minimum yield the lower admissible count.
    let lower = i128::from(i64::MIN) / SCALE;
    let upper = i128::from(i64::MAX) / SCALE;
    kani::cover!(count == i128::MIN, "smallest input");
    kani::cover!(count == i128::MAX, "largest input");
    kani::cover!(count == lower, "lowest representable count");
    kani::cover!(count == upper, "highest representable count");
    kani::cover!(count == lower - 1, "first count below the range");
    kani::cover!(count == upper + 1, "first count above the range");

    let actual = unit.whole_nanoseconds(count);
    if count < lower || count > upper {
        assert!(actual == Err(ReadRefusal::OutOfRange { unit }));
    } else {
        let Ok(nanoseconds) = actual else {
            panic!("a representable count must be read");
        };
        assert!(i128::from(nanoseconds) == count * SCALE);
    }
}

#[kani::proof]
fn write_nanoseconds() {
    check_write::<1>(Unit::Nanoseconds, rounding(), write_input::<1>());
}

#[kani::proof]
fn write_microseconds() {
    check_coarse_write::<1_000>(Unit::Microseconds);
}

#[kani::proof]
fn write_milliseconds() {
    check_coarse_write::<1_000_000>(Unit::Milliseconds);
}

#[kani::proof]
fn write_seconds() {
    check_coarse_write::<1_000_000_000>(Unit::Seconds);
}

#[kani::proof]
fn read_nanoseconds() {
    check_read::<1>(Unit::Nanoseconds);
}

#[kani::proof]
fn read_microseconds() {
    check_read::<1_000>(Unit::Microseconds);
}

#[kani::proof]
fn read_milliseconds() {
    check_read::<1_000_000>(Unit::Milliseconds);
}

#[kani::proof]
fn read_seconds() {
    check_read::<1_000_000_000>(Unit::Seconds);
}
