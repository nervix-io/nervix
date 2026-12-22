//! `nx_decimal_*`: a decimal's canonical text and its unscaled words.
//!
//! - **Owns.** Writing the canonical text of a decimal a host copied as unscaled words, and the
//!   unscaled words of decimal text a host writes, through the C ABI.
//! - **Depends on.** The shared host decimal and the C ABI boundary.
//! - **Must not know.** Which column, batch or event the words belong to.

use nervix_client_host::{Failure, HostDecimal};
use nervix_models::DecimalType;

use crate::abi;

/// The decimal type of `precision` digits, `scale` of them after the point, refused as an argument
/// when no decimal declares those digits.
fn decimal_type(precision: u8, scale: u8) -> Result<DecimalType, Failure> {
    DecimalType::new(u64::from(precision), u64::from(scale))
        .map_err(|refusal| Failure::invalid_argument("digits", &refusal.to_string()))
}

/// # Safety
///
/// A non-null `words` addresses `words_len` readable bytes, a non-null `text` addresses
/// `text_capacity` writable bytes, and a non-null `text_len` is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_decimal_text(
    words: *const u8,
    words_len: usize,
    precision: u8,
    scale: u8,
    text: *mut u8,
    text_capacity: usize,
    text_len: *mut usize,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the header's contract is this function's.
        abi::outcome(unsafe {
            write_text(
                words,
                words_len,
                precision,
                scale,
                text,
                text_capacity,
                text_len,
            )
        })
    })
}

/// # Safety
///
/// As [`nx_decimal_text`].
unsafe fn write_text(
    words: *const u8,
    words_len: usize,
    precision: u8,
    scale: u8,
    text: *mut u8,
    text_capacity: usize,
    text_len: *mut usize,
) -> Result<(), Failure> {
    abi::require_out(text_len, "text_len")?;
    // SAFETY: the caller guarantees `words_len` readable bytes at a non-null `words`.
    let words = unsafe { abi::input_slice(words, words_len, "words") }?;
    let value = HostDecimal::of_words(words, decimal_type(precision, scale)?)?;
    let canonical = value.text();
    // SAFETY: `text_len` is non-null, and the caller guarantees it is writable.
    unsafe { abi::write(text_len, canonical.len()) };
    if text.is_null() {
        return Ok(());
    }
    if text_capacity < canonical.len() {
        return Err(Failure::invalid_argument(
            "text_capacity",
            &format!(
                "is {text_capacity} bytes, and the text needs {}",
                canonical.len()
            ),
        ));
    }
    // SAFETY: `text` is non-null, and the caller guarantees `text_capacity` writable bytes.
    let target = unsafe { abi::output_slice(text, text_capacity, "text") }?;
    let target = target
        .get_mut(..canonical.len())
        .ok_or_else(|| Failure::invalid_argument("text_capacity", "is smaller than the text"))?;
    target.copy_from_slice(canonical.as_bytes());
    Ok(())
}

/// # Safety
///
/// A non-null `text` addresses `text_len` readable bytes, and a non-null `words` addresses
/// `words_len` writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_decimal_words(
    text: *const u8,
    text_len: usize,
    precision: u8,
    scale: u8,
    words: *mut u8,
    words_len: usize,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the header's contract is this function's.
        abi::outcome(unsafe { write_words(text, text_len, precision, scale, words, words_len) })
    })
}

/// # Safety
///
/// As [`nx_decimal_words`].
unsafe fn write_words(
    text: *const u8,
    text_len: usize,
    precision: u8,
    scale: u8,
    words: *mut u8,
    words_len: usize,
) -> Result<(), Failure> {
    // SAFETY: the caller guarantees `text_len` readable bytes at a non-null `text`.
    let text = unsafe { abi::text(text, text_len, "text") }?;
    let value = HostDecimal::of_text(text, decimal_type(precision, scale)?)?;
    let unscaled = value.words();
    if words_len != unscaled.len() {
        return Err(Failure::invalid_argument(
            "words_len",
            &format!(
                "must be {} bytes for this decimal, not {words_len}",
                unscaled.len()
            ),
        ));
    }
    // SAFETY: the caller guarantees `words_len` writable bytes at a non-null `words`.
    let target = unsafe { abi::output_slice(words, words_len, "words") }?;
    target.copy_from_slice(&unscaled);
    Ok(())
}
