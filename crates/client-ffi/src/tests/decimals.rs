//! A decimal's canonical text and unscaled words through `nx_decimal_text` and `nx_decimal_words`,
//! as a host calls them: the header's contract, case by case.
//!
//! Layer: test harness.
//! - **Owns.** Round trips of decimal text and words of both widths through the C ABI, the length
//!   query, and every refusal the header names.
//! - **Depends on.** The production binding and the vocabulary's decimal values.
//! - **Must not know.** Columns, events or sessions, which copy the words these functions read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::ptr;

use meticulous::ResultExt as _;
use nervix_models::{DecimalType, DecimalValue};

use super::{failure_kind, succeeded};
use crate::{FailureKind, nx_decimal_text, nx_decimal_words};

/// A decimal type of `precision` digits, `scale` of them after the point.
fn digits(precision: u8, scale: u8) -> DecimalType {
    DecimalType::new(u64::from(precision), u64::from(scale))
        .assured("the test's digits are within the bounds")
}

/// The words `nx_decimal_words` writes for `text` under `decimal`.
fn words_of(text: &str, decimal: DecimalType) -> Vec<u8> {
    let digits = decimal.digits();
    let mut words = vec![0_u8; decimal.width().bytes()];
    // SAFETY: `text` and `words` are live buffers of the lengths passed with them.
    succeeded(unsafe {
        nx_decimal_words(
            text.as_ptr(),
            text.len(),
            digits.precision(),
            digits.scale(),
            words.as_mut_ptr(),
            words.len(),
        )
    });
    words
}

/// The canonical text `nx_decimal_text` writes for `words` under `decimal`, after asking for its
/// length with a null buffer.
fn text_of(words: &[u8], decimal: DecimalType) -> String {
    let digits = decimal.digits();
    let mut length = 0;
    // SAFETY: `words` is a live buffer of its length, and a null `text` only asks for the length.
    succeeded(unsafe {
        nx_decimal_text(
            words.as_ptr(),
            words.len(),
            digits.precision(),
            digits.scale(),
            ptr::null_mut(),
            0,
            &mut length,
        )
    });
    let mut text = vec![0_u8; length];
    let mut written = 0;
    // SAFETY: as above, with `text` holding the length just asked for.
    succeeded(unsafe {
        nx_decimal_text(
            words.as_ptr(),
            words.len(),
            digits.precision(),
            digits.scale(),
            text.as_mut_ptr(),
            text.len(),
            &mut written,
        )
    });
    assert_eq!(written, length, "the text takes the length asked for");
    String::from_utf8(text).assured("canonical decimal text is ASCII")
}

/// The words of `value` in native byte order, as a copied column holds them.
fn native(value: DecimalValue) -> Vec<u8> {
    let mut words = value.to_le_bytes().as_slice().to_vec();
    if cfg!(target_endian = "big") {
        words.reverse();
    }
    words
}

#[test]
fn text_and_words_of_both_widths_round_trip_through_the_abi() {
    let narrow = digits(10, 2);
    let wide = digits(40, 4);
    let widest = digits(76, 0);
    for (text, decimal, canonical) in [
        ("19.99", narrow, "19.99"),
        ("-0.05", narrow, "-0.05"),
        ("0", narrow, "0.00"),
        ("-0.00", narrow, "0.00"),
        ("99999999.99", narrow, "99999999.99"),
        ("-99999999.99", narrow, "-99999999.99"),
        ("19.9", wide, "19.9000"),
        (
            "-999999999999999999999999999999999999.9999",
            wide,
            "-999999999999999999999999999999999999.9999",
        ),
        (
            "9999999999999999999999999999999999999999999999999999999999999999999999999999",
            widest,
            "9999999999999999999999999999999999999999999999999999999999999999999999999999",
        ),
    ] {
        let words = words_of(text, decimal);
        let value = DecimalValue::read(text, decimal.digits())
            .assured("every test text is a value of its type");
        assert_eq!(words, native(value), "{text} as {decimal:?}");
        assert_eq!(words.len(), decimal.width().bytes());
        assert_eq!(text_of(&words, decimal), canonical, "{text} as {decimal:?}");
    }
}

#[test]
fn a_text_buffer_below_the_texts_length_is_refused_after_the_length_is_written() {
    let decimal = digits(10, 2);
    let words = words_of("-19.99", decimal);
    let mut text = [0_u8; 5];
    let mut length = 0;
    // SAFETY: `words` and `text` are live buffers of the lengths passed with them.
    let refused = unsafe {
        nx_decimal_text(
            words.as_ptr(),
            words.len(),
            10,
            2,
            text.as_mut_ptr(),
            text.len(),
            &mut length,
        )
    };
    assert_eq!(failure_kind(refused), FailureKind::InvalidArgument);
    assert_eq!(
        length,
        "-19.99".len(),
        "the length is written before the refusal"
    );
    assert_eq!(
        text, [0; 5],
        "nothing is written into a buffer too small for the text"
    );
}

#[test]
fn words_and_text_that_their_digits_do_not_hold_are_refused() {
    let narrow = digits(10, 2);
    let narrow_words = words_of("1.00", narrow);
    let too_many_digits = native(
        DecimalValue::read("12345678901", digits(11, 0).digits())
            .assured("eleven digits fit eleven"),
    );
    let mut length = 0;
    let text_refusal = |words: &[u8], precision: u8, scale: u8, length: &mut usize| {
        // SAFETY: `words` is a live buffer of its length, and a null `text` asks for the length.
        failure_kind(unsafe {
            nx_decimal_text(
                words.as_ptr(),
                words.len(),
                precision,
                scale,
                ptr::null_mut(),
                0,
                length,
            )
        })
    };
    for (words, precision, scale) in [
        // Words of the other width, and words with a digit more than the precision.
        (&narrow_words[..8], 10, 2),
        (&narrow_words[..], 40, 2),
        (&too_many_digits[..], 10, 0),
        // Digits no decimal declares.
        (&narrow_words[..], 0, 0),
        (&narrow_words[..], 77, 0),
        (&narrow_words[..], 10, 11),
    ] {
        assert_eq!(
            text_refusal(words, precision, scale, &mut length),
            FailureKind::InvalidArgument,
            "{} words as DECIMAL<{precision}, {scale}>",
            words.len()
        );
    }
    // SAFETY: `narrow_words` is live, and the null `text_len` is the defect under test.
    let without_length = unsafe {
        nx_decimal_text(
            narrow_words.as_ptr(),
            narrow_words.len(),
            10,
            2,
            ptr::null_mut(),
            0,
            ptr::null_mut(),
        )
    };
    assert_eq!(failure_kind(without_length), FailureKind::InvalidArgument);

    let words_refusal = |text: &str, precision: u8, scale: u8, words_len: usize| {
        let mut words = vec![0_u8; words_len];
        // SAFETY: `text` and `words` are live buffers of the lengths passed with them.
        failure_kind(unsafe {
            nx_decimal_words(
                text.as_ptr(),
                text.len(),
                precision,
                scale,
                words.as_mut_ptr(),
                words.len(),
            )
        })
    };
    for (text, precision, scale, words_len) in [
        // Text read exactly: a digit past the scale or the precision is refused, never rounded.
        ("19.999", 10, 2, 16),
        ("123456789.00", 10, 2, 16),
        ("nineteen", 10, 2, 16),
        ("", 10, 2, 16),
        (".-5", 10, 2, 16),
        // A buffer of the other width, and digits no decimal declares.
        ("19.99", 10, 2, 32),
        ("19.99", 40, 2, 16),
        ("19.99", 77, 2, 32),
    ] {
        assert_eq!(
            words_refusal(text, precision, scale, words_len),
            FailureKind::InvalidArgument,
            "{text:?} as DECIMAL<{precision}, {scale}> into {words_len} bytes"
        );
    }
}
