//! A decimal value as a host holds it: the unscaled words of a copied column, and canonical text.
//!
//! - **Owns.** Reading the value a decimal level's unscaled integer holds, in the native byte order
//!   a copied column writes it in, under its level's digits; writing a value's unscaled integer in
//!   that order; and reading and writing a value's canonical text, refusing text that has more
//!   digits than the level holds rather than rounding it.
//! - **Depends on.** The vocabulary's decimal value and its digits.
//! - **Must not know.** Which column, batch or event the words belong to, or how a host turns the
//!   text into its own decimal type.
//!
//! A copied decimal column holds one unscaled integer per value, the value times ten to its scale,
//! as 16 bytes for a precision up to 38 and 32 above it, in native byte order.

use nervix_models::{DecimalType, DecimalValue};

use crate::failure::Failure;

/// The value and the text of one decimal of a level's digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostDecimal {
    value: DecimalValue,
}

impl HostDecimal {
    /// The value whose unscaled integer `words` holds in native byte order, under `decimal`'s
    /// digits: refused when the words are not the width of those digits or hold more digits than
    /// their precision.
    pub fn of_words(words: &[u8], decimal: DecimalType) -> Result<Self, Failure> {
        let mut little_endian = words.to_vec();
        if cfg!(target_endian = "big") {
            little_endian.reverse();
        }
        match DecimalValue::from_le_bytes(&little_endian, decimal.digits()) {
            Ok(value) => Ok(Self { value }),
            Err(refusal) => Err(Failure::invalid_argument("words", &refusal.to_string())),
        }
    }

    /// The value `text` names under `decimal`'s digits, read exactly: text with more digits after
    /// the point than the scale, or more before it than the precision leaves room for, is refused.
    pub fn of_text(text: &str, decimal: DecimalType) -> Result<Self, Failure> {
        match DecimalValue::read(text, decimal.digits()) {
            Ok(value) => Ok(Self { value }),
            Err(refusal) => Err(Failure::invalid_argument("text", &refusal.to_string())),
        }
    }

    /// The value as the vocabulary holds it.
    pub fn value(&self) -> DecimalValue {
        self.value
    }

    /// The unscaled integer in native byte order: 16 bytes for a precision up to 38, 32 above.
    pub fn words(&self) -> Vec<u8> {
        let mut words = self.value.to_le_bytes().as_slice().to_vec();
        if cfg!(target_endian = "big") {
            words.reverse();
        }
        words
    }

    /// The canonical text: every digit of the scale written, no exponent, and a `-` below zero.
    pub fn text(&self) -> String {
        self.value.to_string()
    }
}
