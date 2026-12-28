//! Outside the layer order: owned Snowflake SQL API identifier and timestamp encodings for the
//! local test harness.
//!
//! - **Owns.** Lossless quoted Snowflake SQL identifier encoding/decoding and exact nanosecond
//!   fractional epoch-second timestamp encoding/decoding, including pre-epoch timestamps.
//! - **Depends on.** Standard integer arithmetic and `error-stack`.
//! - **Must not know.** Nervix product connectors, Docker containers or HTTP transports.

use error_stack::{Report, Result, ResultExt as _};
use meticulous::OptionExt as _;
use thiserror::Error;

const NANOS_PER_SECOND: i128 = 1_000_000_000;
const NANOS_PER_SECOND_U64: u64 = 1_000_000_000;
const MAX_FRACTIONAL_DIGITS: usize = 9;

/// Why a Snowflake harness identifier or timestamp encoding could not be encoded or decoded.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SnowflakeEncodingError {
    #[error("Snowflake identifier must not be empty")]
    EmptyIdentifier,
    #[error("Snowflake identifier must not contain NUL bytes")]
    NulInIdentifier,
    #[error("quoted Snowflake identifier must begin and end with double quotes")]
    MissingQuotes,
    #[error("quoted Snowflake identifier contains an unescaped double quote")]
    UnescapedQuote,
    #[error("Snowflake timestamp string is empty")]
    EmptyTimestamp,
    #[error("Snowflake timestamp string is malformed")]
    MalformedTimestamp,
    #[error("Snowflake timestamp has more than 9 fractional digits")]
    ExcessFractionalDigits,
    #[error("Snowflake timestamp overflows i128 nanoseconds")]
    TimestampOverflow,
}

/// A validated Snowflake SQL identifier that encodes losslessly as a double-quoted identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnowflakeIdentifier(String);

impl SnowflakeIdentifier {
    /// Validate an unquoted Snowflake identifier name.
    pub fn new(raw: impl Into<String>) -> Result<Self, SnowflakeEncodingError> {
        let raw = raw.into();
        if raw.is_empty() {
            return Err(Report::new(SnowflakeEncodingError::EmptyIdentifier));
        }
        if raw.contains('\0') {
            return Err(Report::new(SnowflakeEncodingError::NulInIdentifier));
        }
        Ok(Self(raw))
    }

    /// The raw unquoted identifier text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Encode this identifier as a double-quoted Snowflake SQL identifier, doubling embedded `"`
    /// characters.
    #[must_use]
    pub fn quote(&self) -> String {
        let capacity = self.0.len().checked_add(2).unwrap_or(self.0.len());
        let mut quoted = String::with_capacity(capacity);
        quoted.push('"');
        for ch in self.0.chars() {
            if ch == '"' {
                quoted.push('"');
            }
            quoted.push(ch);
        }
        quoted.push('"');
        quoted
    }

    /// Decode a double-quoted Snowflake SQL identifier back to its exact unquoted text.
    pub fn unquote(quoted: &str) -> Result<Self, SnowflakeEncodingError> {
        let Some(inner) = quoted.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
            return Err(Report::new(SnowflakeEncodingError::MissingQuotes));
        };
        if inner.is_empty() {
            return Err(Report::new(SnowflakeEncodingError::EmptyIdentifier));
        }
        let mut decoded = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '\0' {
                return Err(Report::new(SnowflakeEncodingError::NulInIdentifier));
            }
            if ch == '"' {
                if chars.next() != Some('"') {
                    return Err(Report::new(SnowflakeEncodingError::UnescapedQuote));
                }
                decoded.push('"');
            } else {
                decoded.push(ch);
            }
        }
        Self::new(decoded)
    }
}

/// Exact nanosecond timestamp since the Unix epoch (`1970-01-01T00:00:00Z`), supporting both
/// pre-epoch negative values (such as `-1ns` -> `"-0.000000001"`) and post-epoch values in the
/// Snowflake SQL API v2 fractional-seconds text format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnowflakeTimestampNanos(i128);

impl SnowflakeTimestampNanos {
    /// Construct from exact nanoseconds since the Unix epoch.
    #[must_use]
    pub const fn from_nanos(nanos: i128) -> Self {
        Self(nanos)
    }

    /// Exact nanoseconds since the Unix epoch.
    #[must_use]
    pub const fn as_nanos(self) -> i128 {
        self.0
    }

    /// Encode into Snowflake SQL API v2 fractional epoch-seconds text with 9 fractional digits.
    #[must_use]
    pub fn encode(self) -> String {
        let negative = self.0 < 0;
        let magnitude = self.0.unsigned_abs();
        let whole_seconds = magnitude / u128::from(NANOS_PER_SECOND_U64);
        let fractional_nanos = magnitude % u128::from(NANOS_PER_SECOND_U64);
        if negative {
            format!("-{whole_seconds}.{fractional_nanos:09}")
        } else {
            format!("{whole_seconds}.{fractional_nanos:09}")
        }
    }

    /// Decode a Snowflake SQL API v2 fractional epoch-seconds string (with up to 9 fractional
    /// digits, optional leading `-`, and optional fractional part) into exact nanoseconds.
    pub fn decode(text: &str) -> Result<Self, SnowflakeEncodingError> {
        if text.is_empty() {
            return Err(Report::new(SnowflakeEncodingError::EmptyTimestamp));
        }
        let (negative, unsigned) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        if unsigned.is_empty() {
            return Err(Report::new(SnowflakeEncodingError::MalformedTimestamp));
        }
        let (whole_str, frac_str) = match unsigned.split_once('.') {
            Some((whole, frac)) => {
                if whole.is_empty() || frac.is_empty() || frac.contains('.') {
                    return Err(Report::new(SnowflakeEncodingError::MalformedTimestamp));
                }
                (whole, Some(frac))
            }
            None => (unsigned, None),
        };
        if !whole_str.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Report::new(SnowflakeEncodingError::MalformedTimestamp));
        }
        let whole_seconds: u128 = whole_str
            .parse::<u128>()
            .change_context(SnowflakeEncodingError::TimestampOverflow)?;
        let fractional_nanos = match frac_str {
            None => 0_u128,
            Some(frac) => parse_fractional_nanos(frac)?,
        };
        let Some(seconds_nanos) = whole_seconds.checked_mul(u128::from(NANOS_PER_SECOND_U64))
        else {
            return Err(Report::new(SnowflakeEncodingError::TimestampOverflow));
        };
        let Some(total_magnitude) = seconds_nanos.checked_add(fractional_nanos) else {
            return Err(Report::new(SnowflakeEncodingError::TimestampOverflow));
        };
        let signed = signed_nanos_from_magnitude(negative, total_magnitude)?;
        Ok(Self(signed))
    }
}

fn parse_fractional_nanos(frac: &str) -> Result<u128, SnowflakeEncodingError> {
    if frac.len() > MAX_FRACTIONAL_DIGITS {
        return Err(Report::new(SnowflakeEncodingError::ExcessFractionalDigits));
    }
    if !frac.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Report::new(SnowflakeEncodingError::MalformedTimestamp));
    }
    let parsed: u128 = frac
        .parse::<u128>()
        .change_context(SnowflakeEncodingError::MalformedTimestamp)?;
    let missing_digits = MAX_FRACTIONAL_DIGITS
        .checked_sub(frac.len())
        .verified("frac.len() <= MAX_FRACTIONAL_DIGITS was checked above");
    let scale = 10_u128.pow(u32::try_from(missing_digits).unwrap_or(0));
    parsed
        .checked_mul(scale)
        .ok_or_else(|| Report::new(SnowflakeEncodingError::TimestampOverflow))
}

fn signed_nanos_from_magnitude(
    negative: bool,
    magnitude: u128,
) -> Result<i128, SnowflakeEncodingError> {
    if negative {
        if magnitude == 0 {
            return Ok(0);
        }
        let min_magnitude = i128::MIN.unsigned_abs();
        if magnitude == min_magnitude {
            return Ok(i128::MIN);
        }
        let positive = i128::try_from(magnitude)
            .map_err(|_| Report::new(SnowflakeEncodingError::TimestampOverflow))?;
        positive
            .checked_neg()
            .ok_or_else(|| Report::new(SnowflakeEncodingError::TimestampOverflow))
    } else {
        i128::try_from(magnitude)
            .map_err(|_| Report::new(SnowflakeEncodingError::TimestampOverflow))
    }
}

/// Convert a whole-second count and nanosecond offset (`0..1_000_000_000`) to
/// [`SnowflakeTimestampNanos`].
pub fn timestamp_from_unix_parts(
    seconds: i64,
    subsec_nanos: u32,
) -> Result<SnowflakeTimestampNanos, SnowflakeEncodingError> {
    if i128::from(subsec_nanos) >= NANOS_PER_SECOND {
        return Err(Report::new(SnowflakeEncodingError::MalformedTimestamp));
    }
    let Some(sec_nanos) = i128::from(seconds).checked_mul(NANOS_PER_SECOND) else {
        return Err(Report::new(SnowflakeEncodingError::TimestampOverflow));
    };
    let Some(nanos) = sec_nanos.checked_add(i128::from(subsec_nanos)) else {
        return Err(Report::new(SnowflakeEncodingError::TimestampOverflow));
    };
    Ok(SnowflakeTimestampNanos::from_nanos(nanos))
}

#[cfg(test)]
mod tests {
    use super::{
        SnowflakeEncodingError, SnowflakeIdentifier, SnowflakeTimestampNanos,
        timestamp_from_unix_parts,
    };

    #[test]
    fn identifier_quoting_preserves_mixed_case_quotes_and_unicode() {
        let cases = [
            "MixedCase",
            "has \"embedded\" quotes",
            "O'Reilly — 日本語",
            "\"already\"",
        ];
        for raw in cases {
            let identifier = SnowflakeIdentifier::new(raw).expect("valid identifier");
            let quoted = identifier.quote();
            let decoded = SnowflakeIdentifier::unquote(&quoted).expect("valid quoted identifier");
            assert_eq!(decoded, identifier);
        }
        assert_eq!(
            SnowflakeIdentifier::new("Mixed\"Case")
                .expect("valid")
                .quote(),
            "\"Mixed\"\"Case\""
        );
    }

    #[test]
    fn identifier_rejects_empty_nul_and_unescaped_quotes() {
        assert_eq!(
            SnowflakeIdentifier::new("").unwrap_err().current_context(),
            &SnowflakeEncodingError::EmptyIdentifier
        );
        assert_eq!(
            SnowflakeIdentifier::new("bad\0id")
                .unwrap_err()
                .current_context(),
            &SnowflakeEncodingError::NulInIdentifier
        );
        assert_eq!(
            SnowflakeIdentifier::unquote("unquoted")
                .unwrap_err()
                .current_context(),
            &SnowflakeEncodingError::MissingQuotes
        );
        assert_eq!(
            SnowflakeIdentifier::unquote("\"bad\"quote\"")
                .unwrap_err()
                .current_context(),
            &SnowflakeEncodingError::UnescapedQuote
        );
    }

    #[test]
    fn timestamp_encoding_handles_pre_epoch_epoch_and_post_epoch_nanoseconds() {
        let pre_epoch_one_ns = SnowflakeTimestampNanos::from_nanos(-1);
        assert_eq!(pre_epoch_one_ns.encode(), "-0.000000001");
        assert_eq!(
            SnowflakeTimestampNanos::decode("-0.000000001").expect("decode -1ns"),
            pre_epoch_one_ns
        );
        assert_eq!(
            timestamp_from_unix_parts(-1, 999_999_999).expect("1969-12-31T23:59:59.999999999Z"),
            pre_epoch_one_ns
        );

        let pre_epoch_full = SnowflakeTimestampNanos::from_nanos(-1_234_567_890);
        assert_eq!(pre_epoch_full.encode(), "-1.234567890");
        assert_eq!(
            SnowflakeTimestampNanos::decode("-1.234567890").expect("decode negative"),
            pre_epoch_full
        );

        let epoch = SnowflakeTimestampNanos::from_nanos(0);
        assert_eq!(epoch.encode(), "0.000000000");
        assert_eq!(
            SnowflakeTimestampNanos::decode("0").expect("decode integer zero"),
            epoch
        );

        let post_epoch = SnowflakeTimestampNanos::from_nanos(1_767_323_045_123_456_789);
        assert_eq!(post_epoch.encode(), "1767323045.123456789");
        assert_eq!(
            SnowflakeTimestampNanos::decode("1767323045.123456789").expect("decode post-epoch"),
            post_epoch
        );
        assert_eq!(
            SnowflakeTimestampNanos::decode("1.5").expect("decode short fraction"),
            SnowflakeTimestampNanos::from_nanos(1_500_000_000)
        );
    }

    #[test]
    fn timestamp_decoding_rejects_malformed_inputs() {
        assert_eq!(
            SnowflakeTimestampNanos::decode("")
                .unwrap_err()
                .current_context(),
            &SnowflakeEncodingError::EmptyTimestamp
        );
        assert_eq!(
            SnowflakeTimestampNanos::decode("1.1234567890")
                .unwrap_err()
                .current_context(),
            &SnowflakeEncodingError::ExcessFractionalDigits
        );
        for bad in ["-", ".1", "1.", "1.2.3", "+1.0", "1e5", "abc"] {
            assert_eq!(
                SnowflakeTimestampNanos::decode(bad)
                    .unwrap_err()
                    .current_context(),
                &SnowflakeEncodingError::MalformedTimestamp,
                "input {bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn bolero_snowflake_identifier_quote_unquote_round_trip() {
        bolero::check!().for_each(|input: &[u8]| {
            let mut raw = String::new();
            for &byte in input.iter().take(64) {
                match byte % 8 {
                    0 => raw.push('"'),
                    1 => raw.push('\''),
                    2 => raw.push('A'),
                    3 => raw.push('z'),
                    4 => raw.push('_'),
                    5 => raw.push('0'),
                    6 => raw.push('日'),
                    _ => raw.push(' '),
                }
            }
            if raw.is_empty() {
                raw.push('X');
            }
            let identifier = SnowflakeIdentifier::new(raw).expect("non-empty NUL-free identifier");
            let quoted = identifier.quote();
            let decoded = SnowflakeIdentifier::unquote(&quoted).expect("round-trip decode");
            assert_eq!(decoded, identifier);
        });
    }

    #[test]
    fn bolero_snowflake_timestamp_nanos_round_trip() {
        bolero::check!().for_each(|input: &[u8]| {
            let mut bytes = [0_u8; 16];
            let copy_len = input.len().min(bytes.len());
            bytes[..copy_len].copy_from_slice(&input[..copy_len]);
            let nanos = i128::from_le_bytes(bytes);
            let timestamp = SnowflakeTimestampNanos::from_nanos(nanos);
            let encoded = timestamp.encode();
            let decoded = SnowflakeTimestampNanos::decode(&encoded).expect("round-trip decode");
            assert_eq!(decoded, timestamp);
        });
    }
}
