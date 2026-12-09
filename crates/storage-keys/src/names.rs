//! Names the key document gives its scope, keys, dictionary entries, roots and generations.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The one name rule every key-document name and derivation input shares.
//! - **Depends on.** Nothing beyond the standard library and typed reports.
//! - **Must not know.** Documents, secrets, providers or runtime policy.

use std::fmt;

use error_stack::{Report, Result};
use meticulous::ResultExt as _;
use thiserror::Error;

/// The longest name, in bytes.
///
/// The derivation input carries every name behind a one-byte length (see the storage keys
/// chapter's derivation input), so a longer name has no encoding.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter's derivation input prefixes each name with one length \
                  byte"
    )
)]
pub const MAX_NAME_BYTES: usize = 255;

/// Why a name was refused.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum NameError {
    #[error("a name must not be empty")]
    Empty,
    #[error("a name of {length} bytes exceeds the {MAX_NAME_BYTES}-byte limit")]
    TooLong { length: usize },
    #[error("a name must not contain control characters")]
    ControlCharacter,
}

/// One validated name: 1 to 255 bytes of UTF-8 with no control characters, compared exactly.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Name(Box<str>);

impl Name {
    pub fn new(text: &str) -> Result<Self, NameError> {
        if text.is_empty() {
            return Err(Report::new(NameError::Empty));
        }
        if text.len() > MAX_NAME_BYTES {
            return Err(Report::new(NameError::TooLong { length: text.len() }));
        }
        if text.chars().any(char::is_control) {
            return Err(Report::new(NameError::ControlCharacter));
        }
        Ok(Self(Box::from(text)))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The name's length, which [`MAX_NAME_BYTES`] bounds to one byte.
    pub(crate) fn length_byte(&self) -> u8 {
        u8::try_from(self.0.len())
            .assured("Name::new refuses a name longer than MAX_NAME_BYTES, one byte's range")
    }
}

impl fmt::Debug for Name {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, formatter)
    }
}

impl fmt::Display for Name {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    #[test]
    fn names_hold_their_exact_text_within_the_rule() {
        let longest = "n".repeat(MAX_NAME_BYTES);
        assert_eq!(
            Name::new(&longest).map(|name| name.length_byte()).ok(),
            Some(u8::MAX)
        );
        assert_eq!(
            Name::new("billing-default")
                .map(|name| name.to_string())
                .ok(),
            Some("billing-default".to_owned())
        );
        let refusals = [
            (String::new(), NameError::Empty),
            (
                "n".repeat(MAX_NAME_BYTES + 1),
                NameError::TooLong {
                    length: MAX_NAME_BYTES + 1,
                },
            ),
            ("tab\there".to_owned(), NameError::ControlCharacter),
        ];
        for (text, expected) in refusals {
            let refused = Name::new(&text).map_err(|report| report.current_context().clone());
            assert_eq!(refused, Err(expected));
        }
    }
}
