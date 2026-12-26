//! Percent-encoded connector header configuration.
//!
//! Layer: connector declarations.
//! - **Owns.** Ordered header names and once-decoded values from declared configuration.
//! - **Depends on.** Percent encoding and typed configuration diagnostics.
//! - **Must not know.** HTTP clients, transports or graph execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns percent-encoded header configuration in the declaration contract"
    )
)]

use error_stack::Report;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderPair {
    name: String,
    value: String,
}

impl HeaderPair {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn value(&self) -> &str {
        &self.value
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PercentEncodedHeaders {
    pairs: Vec<HeaderPair>,
}

#[derive(Debug, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "declared header format refusals contain no input values"
    )
)]
pub enum HeaderPairsError {
    #[error("header entries require name=value")]
    Entry,
    #[error("header entries require a nonempty name")]
    Name,
}

impl PercentEncodedHeaders {
    pub fn parse(raw: &str) -> Result<Self, Report<HeaderPairsError>> {
        let mut pairs = Vec::new();
        if raw.trim().is_empty() {
            return Ok(Self { pairs });
        }
        for entry in raw.split(',') {
            let Some((name, value)) = entry.split_once('=') else {
                return Err(Report::new(HeaderPairsError::Entry));
            };
            let name = name.trim().to_ascii_lowercase();
            if name.is_empty() {
                return Err(Report::new(HeaderPairsError::Name));
            }
            let value = percent_encoding::percent_decode_str(value.trim())
                .decode_utf8_lossy()
                .into_owned();
            pairs.push(HeaderPair { name, value });
        }
        Ok(Self { pairs })
    }

    pub fn into_pairs(self) -> Vec<HeaderPair> {
        self.pairs
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;

    use super::{HeaderPairsError, PercentEncodedHeaders};

    #[test]
    fn decoding_preserves_escaped_whitespace_plus_equals_and_invalid_utf8_replacement() {
        let pairs =
            PercentEncodedHeaders::parse(" Example = %20a+b%2Bc%3Dd%2C%2520%20,example=%FF ")
                .assured("both entries have complete names and values")
                .into_pairs();
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs[0].name(), "example");
        assert_eq!(pairs[0].value(), " a+b+c=d,%20 ");
        assert_eq!(pairs[1].name(), "example");
        assert_eq!(pairs[1].value(), "\u{fffd}");
        assert!(
            PercentEncodedHeaders::parse(" \t ")
                .assured("empty headers are optional")
                .into_pairs()
                .is_empty()
        );
        for (raw, expected) in [
            ("missing-equals", HeaderPairsError::Entry),
            (" =secret", HeaderPairsError::Name),
        ] {
            assert_eq!(
                PercentEncodedHeaders::parse(raw)
                    .expect_err("the header shape is incomplete")
                    .current_context(),
                &expected
            );
        }
    }
}
