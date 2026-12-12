use super::*;

/// Each value of `payload` as jaq's slice reader reads the whole payload, in a form tests compare.
fn whole_payload_values(format: JaqStreamingFormat, payload: &[u8]) -> Vec<String> {
    let mut read = Vec::new();
    match format {
        JaqStreamingFormat::Json => {
            for value in jaq_json::read::parse_many(payload) {
                let value =
                    value.unwrap_or_else(|error| panic!("the payload is well formed: {error}"));
                read.push(format!("{value:?}"));
            }
        }
        JaqStreamingFormat::Cbor => {
            for value in jaq_read::cbor::parse_many(payload) {
                let value =
                    value.unwrap_or_else(|error| panic!("the payload is well formed: {error}"));
                read.push(format!("{value:?}"));
            }
        }
    }
    read
}

/// Each value of `payload` read piece by piece. A piece ends at the next of `ends` after the bytes
/// read so far, or with the payload, and starts where the piece before it stopped reading.
fn piecewise_values(format: JaqStreamingFormat, payload: &[u8], ends: &[usize]) -> Vec<String> {
    let mut piece_ends: Vec<usize> = ends.iter().map(|end| (*end).min(payload.len())).collect();
    piece_ends.sort_unstable();
    piece_ends.push(payload.len());
    let mut read = Vec::new();
    let mut from = 0;
    for end in piece_ends {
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
                PieceValue::End => return read,
                PieceValue::Malformed(error) => {
                    panic!("a piece of a well formed payload is malformed: {error:#}")
                }
            }
        }
        from += values.read_bytes();
    }
    panic!("the piece that ends with the payload ends its reading")
}

const JAQ_JSON_PAYLOAD: &[u8] = br#"{"user_id":1,"tags":["a","b"]}
{"user_id":2}  12 34 -0.5e3 NaN Infinity -Infinity
# a comment between values
[1,2,{"nested":true}] b"bytes\x41" {1:"a key that is a number"} "text" null true false 7"#;

#[test]
fn a_payload_read_as_one_piece_yields_every_value_jaq_reads_from_it_in_order() {
    let expected = whole_payload_values(JaqStreamingFormat::Json, JAQ_JSON_PAYLOAD);
    assert_eq!(expected.len(), 16);
    let mut values =
        JaqStreamingFormat::Json.piece_values(JAQ_JSON_PAYLOAD, PieceReach::PayloadEnd);
    let mut read = Vec::new();
    while let PieceValue::Value(value) = values.next_value() {
        read.push(format!("{:?}", value.0));
    }
    assert_eq!(read, expected);
    assert_eq!(values.read_bytes(), JAQ_JSON_PAYLOAD.len());
}

#[test]
fn pieces_cut_at_every_byte_yield_the_values_of_the_whole_payload() {
    let expected = whole_payload_values(JaqStreamingFormat::Json, JAQ_JSON_PAYLOAD);
    for split in 0..=JAQ_JSON_PAYLOAD.len() {
        let read = piecewise_values(JaqStreamingFormat::Json, JAQ_JSON_PAYLOAD, &[split]);
        assert_eq!(read, expected, "split after byte {split}");
    }
    let every_byte: Vec<usize> = (0..=JAQ_JSON_PAYLOAD.len()).collect();
    assert_eq!(
        piecewise_values(JaqStreamingFormat::Json, JAQ_JSON_PAYLOAD, &every_byte),
        expected
    );
}

#[test]
fn a_value_ends_where_the_piece_reports_the_bytes_read() {
    let piece = br#"{"a":1} [2, 3]  "x""#;
    let mut values = JaqStreamingFormat::Json.piece_values(piece, PieceReach::PayloadEnd);
    let mut ends = Vec::new();
    while let PieceValue::Value(_) = values.next_value() {
        ends.push(values.read_bytes());
    }
    assert_eq!(ends, [7, 14, 19]);
}

#[test]
fn a_number_at_the_end_of_a_piece_waits_for_the_digits_after_it() {
    let mut values = JaqStreamingFormat::Json.piece_values(b"12", PieceReach::More);
    assert!(matches!(values.next_value(), PieceValue::NeedMore));
    assert_eq!(values.read_bytes(), 0);

    let mut values = JaqStreamingFormat::Json.piece_values(b"1234 ", PieceReach::More);
    let PieceValue::Value(value) = values.next_value() else {
        panic!("a number followed by a space is complete");
    };
    let expected = jaq_json::read::parse_single(b"1234").expect("jaq reads one number");
    assert_eq!(format!("{:?}", value.0), format!("{expected:?}"));
    assert_eq!(values.read_bytes(), 4);
    assert!(matches!(values.next_value(), PieceValue::NeedMore));
    assert_eq!(values.read_bytes(), 4);

    let mut values = JaqStreamingFormat::Json.piece_values(b"12", PieceReach::PayloadEnd);
    assert!(matches!(values.next_value(), PieceValue::Value(_)));
    assert!(matches!(values.next_value(), PieceValue::End));
}

#[test]
fn a_value_a_piece_cuts_off_waits_for_the_rest_and_is_malformed_at_the_payload_end() {
    let cut_off: [&[u8]; 10] = [
        b"nu",
        b"tr",
        b"fals",
        b"Infin",
        b"-Infin",
        b"Na",
        br#"b"by"#,
        br#""tex"#,
        br#"{"a":"#,
        b"[1, 2",
    ];
    for piece in cut_off {
        let mut values = JaqStreamingFormat::Json.piece_values(piece, PieceReach::More);
        let read = values.next_value();
        assert!(
            matches!(read, PieceValue::NeedMore),
            "{:?} waits for more, but read {read:?}",
            String::from_utf8_lossy(piece)
        );
        assert_eq!(values.read_bytes(), 0);
        let mut values = JaqStreamingFormat::Json.piece_values(piece, PieceReach::PayloadEnd);
        let read = values.next_value();
        assert!(
            matches!(read, PieceValue::Malformed(_)),
            "{:?} is malformed at the payload's end, but read {read:?}",
            String::from_utf8_lossy(piece)
        );
    }
}

#[test]
fn a_malformed_value_is_malformed_whatever_follows_it() {
    let piece = b"{\"a\":1}\n{\"a\" 2}\n";
    let mut values = JaqStreamingFormat::Json.piece_values(piece, PieceReach::More);
    assert!(matches!(values.next_value(), PieceValue::Value(_)));
    let PieceValue::Malformed(report) = values.next_value() else {
        panic!("a member without its colon is malformed");
    };
    assert!(matches!(
        report.current_context(),
        JaqFormatError::Decode {
            format: JaqNativeFormat::Json
        }
    ));
    assert_eq!(values.read_bytes(), 7);
}

#[test]
fn space_and_comments_after_the_last_value_of_a_piece_wait_for_more() {
    let mut values = JaqStreamingFormat::Json.piece_values(b"1 # a comment", PieceReach::More);
    assert!(matches!(values.next_value(), PieceValue::Value(_)));
    assert!(matches!(values.next_value(), PieceValue::NeedMore));
    assert_eq!(values.read_bytes(), 1);

    let mut values =
        JaqStreamingFormat::Json.piece_values(b"1 # a comment", PieceReach::PayloadEnd);
    assert!(matches!(values.next_value(), PieceValue::Value(_)));
    assert!(matches!(values.next_value(), PieceValue::End));
}

fn cbor_sequence(values: &[serde_json::Value]) -> Vec<u8> {
    let mut encoded = Vec::new();
    for value in values {
        ciborium::into_writer(value, &mut encoded).expect("a JSON value has a CBOR encoding");
    }
    encoded
}

#[test]
fn a_cbor_sequence_cut_at_every_byte_yields_every_item_once() {
    let payload = cbor_sequence(&[
        serde_json::json!({"user_id": 41, "payload": "first"}),
        serde_json::json!([1, 2.5, "x", null, true]),
        serde_json::json!("a string item"),
        serde_json::json!(-7),
    ]);
    let expected = whole_payload_values(JaqStreamingFormat::Cbor, &payload);
    assert_eq!(expected.len(), 4);
    for split in 0..=payload.len() {
        let read = piecewise_values(JaqStreamingFormat::Cbor, &payload, &[split]);
        assert_eq!(read, expected, "split after byte {split}");
    }
    let every_byte: Vec<usize> = (0..=payload.len()).collect();
    assert_eq!(
        piecewise_values(JaqStreamingFormat::Cbor, &payload, &every_byte),
        expected
    );
}

#[test]
fn a_cbor_item_a_piece_cuts_off_waits_for_the_rest_and_is_malformed_at_the_payload_end() {
    let mut payload = cbor_sequence(&[serde_json::json!({"user_id": 41})]);
    let complete = payload.len();
    payload.extend_from_slice(&cbor_sequence(&[serde_json::json!({"user_id": 42})])[..3]);

    let mut values = JaqStreamingFormat::Cbor.piece_values(&payload, PieceReach::More);
    assert!(matches!(values.next_value(), PieceValue::Value(_)));
    assert_eq!(values.read_bytes(), complete);
    assert!(matches!(values.next_value(), PieceValue::NeedMore));
    assert_eq!(values.read_bytes(), complete);

    let mut values = JaqStreamingFormat::Cbor.piece_values(&payload, PieceReach::PayloadEnd);
    assert!(matches!(values.next_value(), PieceValue::Value(_)));
    assert!(matches!(values.next_value(), PieceValue::Malformed(_)));

    let mut values =
        JaqStreamingFormat::Cbor.piece_values(&payload[..complete], PieceReach::PayloadEnd);
    assert!(matches!(values.next_value(), PieceValue::Value(_)));
    assert!(matches!(values.next_value(), PieceValue::End));
}

#[test]
fn a_value_holds_at_least_the_bytes_of_its_strings_and_a_node_for_each_member() {
    let small =
        JaqInput(jaq_json::read::parse_single(br#"{"a":"x"}"#).expect("jaq reads one object"));
    let text = "y".repeat(10_000);
    let large = JaqInput(
        jaq_json::read::parse_single(
            format!(r#"{{"a":"{text}","b":[1,2,3,4,5,6,7,8]}}"#).as_bytes(),
        )
        .expect("jaq reads one object"),
    );
    let node: u64 = size_of::<JaqVal>().arch_into();
    assert!(small.held_bytes() > node);
    assert!(large.held_bytes() >= 10_000 + 10 * node);
    assert!(large.held_bytes() > small.held_bytes());
}
