//! Where values end in JSON and CBOR payloads read piece by piece.
//!
//! Layer: test harness.
//!
//! - **Owns.** Generated JSON and CBOR payloads of jaq's whole dialect cut into pieces at arbitrary
//!   points, arbitrary malformed bytes, and the oracle: jaq's own slice reader over the whole
//!   payload.
//! - **Depends on.** The streaming readers and jaq's readers.
//! - **Must not know.** Programs, codecs, schemas or ingest groups.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use serde_json::{Value as JsonValue, json};

use super::{JaqStreamingFormat, PieceReach, PieceValue};

/// The most values one generated payload holds.
const VALUES: usize = 12;

/// How one value of a generated JSON payload is written, with jaq's extensions among them.
fn json_value(kind: u8, drawn: u64) -> String {
    let small = drawn % 1000;
    match kind % 12 {
        0 => format!("{small}"),
        1 => format!("-{small}.{}", drawn % 97),
        2 => format!("{small}e{}", drawn % 5),
        3 => format!("{{\"user_id\":{small},\"name\":\"user {small}\"}}"),
        4 => format!("[{small},\"x\",null,true,[{}]]", drawn % 7),
        5 => format!("\"text {small} with \\\"quotes\\\" and \\u00e9\""),
        6 => "NaN".to_string(),
        7 => {
            if drawn.is_multiple_of(2) {
                "Infinity".to_string()
            } else {
                "-Infinity".to_string()
            }
        }
        8 => format!("b\"bytes\\x{:02x}\"", drawn % 256),
        9 => format!("{{{small}:\"a key that is a number\"}}"),
        10 => {
            ["null", "true", "false"][usize::try_from(drawn % 3).assured("below three")].to_string()
        }
        _ => format!(
            "{{\"nested\":{{\"deep\":[{small},{{\"x\":{}}}]}}}}",
            drawn % 11
        ),
    }
}

/// What separates two values: space, a line break, a comment, or nothing where both values end
/// on their own syntax.
fn separator(kind: u8, previous_self_delimited: bool, next_self_delimited: bool) -> &'static str {
    match kind % 5 {
        0 => "\n",
        1 => " ",
        2 => "\n# a comment, with \"quotes\" and [brackets]\n",
        3 => "\t\r\n",
        _ if previous_self_delimited && next_self_delimited => "",
        _ => "  ",
    }
}

/// Whether the JSON value of `kind` ends with a byte of its own, so the next value may follow it
/// directly.
fn self_delimited(kind: u8) -> bool {
    matches!(kind % 12, 3 | 4 | 5 | 8 | 9 | 11)
}

/// A JSON payload of jaq's dialect built from `drawn`.
fn json_payload(drawn: &[(u8, u64)]) -> Vec<u8> {
    let mut payload = String::new();
    let mut previous: Option<u8> = None;
    for &(kind, value) in drawn.iter().take(VALUES) {
        if let Some(previous) = previous {
            payload.push_str(separator(
                u8::try_from(value % 251).assured("below 251"),
                self_delimited(previous),
                self_delimited(kind),
            ));
        }
        payload.push_str(&json_value(kind, value));
        previous = Some(kind);
    }
    payload.into_bytes()
}

/// A CBOR sequence built from `drawn`.
fn cbor_payload(drawn: &[(u8, u64)]) -> Vec<u8> {
    let mut payload = Vec::new();
    for &(kind, value) in drawn.iter().take(VALUES) {
        let item: JsonValue = match kind % 6 {
            0 => json!(value),
            1 => json!(-i64::try_from(value % 1_000_000).assured("below a million")),
            2 => json!(format!("text {value}")),
            3 => json!({"user_id": value, "tags": ["a", "b"]}),
            4 => json!([value % 10, null, true, 1.5]),
            _ => json!(null),
        };
        ciborium::into_writer(&item, &mut payload).assured("a JSON value has a CBOR encoding");
    }
    payload
}

/// The values jaq's slice reader reads from the whole payload until its first failure, and
/// whether it failed.
fn whole_payload_values(format: JaqStreamingFormat, payload: &[u8]) -> (Vec<String>, bool) {
    let mut read = Vec::new();
    match format {
        JaqStreamingFormat::Json => {
            for value in jaq_json::read::parse_many(payload) {
                match value {
                    Ok(value) => read.push(format!("{value:?}")),
                    Err(_) => return (read, true),
                }
            }
        }
        JaqStreamingFormat::Cbor => {
            for value in jaq_fmts::read::cbor::parse_many(payload) {
                match value {
                    Ok(value) => read.push(format!("{value:?}")),
                    Err(_) => return (read, true),
                }
            }
        }
    }
    (read, false)
}

/// The values read from the payload in pieces, each ending at the next of `cuts` after the bytes
/// read so far or with the payload, until the first failure, and whether there was one.
fn piecewise_values(
    format: JaqStreamingFormat,
    payload: &[u8],
    cuts: &[u16],
) -> (Vec<String>, bool) {
    let mut ends: Vec<usize> = Vec::new();
    for cut in cuts {
        ends.push(usize::from(*cut) % (payload.len() + 1));
    }
    ends.sort_unstable();
    ends.push(payload.len());
    let mut read = Vec::new();
    let mut from = 0_usize;
    for end in ends {
        if end < from {
            continue;
        }
        let reach = if end == payload.len() {
            PieceReach::PayloadEnd
        } else {
            PieceReach::More
        };
        let mut values = format.piece_values(&payload[from..end], reach);
        loop {
            match values.next_value() {
                PieceValue::Value(value) => read.push(format!("{:?}", value.0)),
                PieceValue::NeedMore => {
                    assert_eq!(
                        reach,
                        PieceReach::More,
                        "the payload's last piece needs nothing more"
                    );
                    break;
                }
                PieceValue::End => return (read, false),
                PieceValue::Malformed(_) => return (read, true),
            }
        }
        from = from
            .checked_add(values.read_bytes())
            .assured("a piece reads at most its own bytes");
    }
    panic!("the piece that ends with the payload ends its reading")
}

#[test]
fn bolero_value_boundaries_match_jaqs_own_reader_at_every_split() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<(bool, Vec<(u8, u64)>, Vec<u16>)>()
        .for_each(|(cbor, drawn, cuts)| {
            let (format, payload) = if *cbor {
                (JaqStreamingFormat::Cbor, cbor_payload(drawn))
            } else {
                (JaqStreamingFormat::Json, json_payload(drawn))
            };
            let (expected, failed) = whole_payload_values(format, &payload);
            assert!(!failed, "a generated payload is well formed: {payload:?}");
            assert_eq!(expected.len(), drawn.len().min(VALUES));
            let (read, failed) = piecewise_values(format, &payload, cuts);
            assert!(
                !failed,
                "the pieces of a well formed payload are well formed"
            );
            assert_eq!(read, expected, "{format:?} payload cut at {cuts:?}");
            assert_space_before_a_value_is_no_part_of_it(format, &payload, cuts.len(), &expected);
        });
}

/// Space before a value, which an arriving payload's decoding skips, is no part of a value:
/// reading after it yields `expected`, the values of `payload`, which a separator chosen by
/// `drawn` precedes.
fn assert_space_before_a_value_is_no_part_of_it(
    format: JaqStreamingFormat,
    payload: &[u8],
    drawn: usize,
    expected: &[String],
) {
    let mut spaced = Vec::new();
    if format == JaqStreamingFormat::Json {
        let kind = u8::try_from(drawn % 251).assured("below 251");
        spaced.extend_from_slice(separator(kind, false, false).as_bytes());
    }
    spaced.extend_from_slice(payload);
    let skipped = format.leading_space(&spaced);
    let space = spaced
        .get(..skipped)
        .assured("the space lies within the payload");
    assert!(
        space.iter().all(u8::is_ascii_whitespace),
        "only space is skipped: {spaced:?}"
    );
    let rest = spaced
        .get(skipped..)
        .assured("the space lies within the payload");
    let (after_space, failed) = whole_payload_values(format, rest);
    assert!(!failed, "the values after the space are well formed");
    assert_eq!(
        after_space, expected,
        "{format:?} payload after {skipped} bytes of space"
    );
}

#[test]
fn bolero_pieces_never_yield_a_value_jaqs_reader_does_not() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<(bool, Vec<u8>, Vec<u16>)>()
        .for_each(|(cbor, payload, cuts)| {
            let format = if *cbor {
                JaqStreamingFormat::Cbor
            } else {
                JaqStreamingFormat::Json
            };
            let (expected, expected_failure) = whole_payload_values(format, payload);
            let (read, failure) = piecewise_values(format, payload, cuts);
            assert_eq!(
                read, expected,
                "{format:?} bytes {payload:?} cut at {cuts:?}"
            );
            assert_eq!(
                failure, expected_failure,
                "{format:?} bytes {payload:?} cut at {cuts:?}"
            );
        });
}
