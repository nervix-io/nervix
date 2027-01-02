//! Codec parser and completion contract tests.

use meticulous::ResultExt as _;
use nervix_models::{
    ClientConfigEntry, CodecJaqFormat, CodecJaqTransformations, CodecProtobufConfig,
    CodecWireFormat, FieldName, WireSchemaName,
};
use rstest::rstest;

use super::*;
use crate::lexer::lex;

fn to_tokens(input: &str) -> Vec<Token> {
    lex(input)
        .expect("lexer should succeed")
        .into_iter()
        .map(|t| t.token)
        .collect()
}

#[rstest]
#[case::xml_with_both_transformations(
    "CREATE JAQ XML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON INGESTION \".payload\" ON EMITTING \"{payload: {user_id}}\";",
    CodecJaqFormat::Xml,
    Some(".payload"),
    Some("{payload: {user_id}}")
)]
#[case::yaml_with_ingestion_transformation(
    "CREATE JAQ YAML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON INGESTION \".payload\";",
    CodecJaqFormat::Yaml,
    Some(".payload"),
    None
)]
#[case::json_with_emitting_transformation(
    "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON EMITTING \"{payload: .}\";",
    CodecJaqFormat::Json,
    None,
    Some("{payload: .}")
)]
#[case::cbor_with_ingestion_transformation(
    "CREATE JAQ CBOR CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON INGESTION \".payload\";",
    CodecJaqFormat::Cbor,
    Some(".payload"),
    None
)]
fn parses_jaq_native_codec_transformations(
    #[case] input: &str,
    #[case] format: CodecJaqFormat,
    #[case] on_ingestion: Option<&str>,
    #[case] on_emitting: Option<&str>,
) {
    let parsed = parse_create_codec_tokens(&to_tokens(input)).expect("parse should succeed");

    assert_eq!(
        parsed.wire_format,
        CodecWireFormat::JaqNative {
            format,
            transformations: CodecJaqTransformations {
                on_ingestion: on_ingestion.map(str::to_string),
                on_emitting: on_emitting.map(str::to_string),
                on_emitting_batch: None,
            },
        }
    );
}

#[test]
fn parses_create_protobuf_codec_with_resource_config_and_message() {
    let tokens = to_tokens(
        "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 2 CONFIG \
         {file = \"notification.proto\", include = \".\"} MESSAGE \"nervix.test.Notification\" TO \
         SCHEMA notification_schema WITH JAQ TRANSFORMATIONS ON INGESTION \".\" ON EMITTING \".\";",
    );
    let parsed = parse_create_codec_tokens(&tokens).expect("parse should succeed");

    assert_eq!(
        parsed.wire_format,
        CodecWireFormat::Protobuf(CodecProtobufConfig {
            resource: nervix_models::ResourceName::parse("proto_bundle").expect("valid identifier"),
            resource_version: RequestedResourceVersion::Number(2),
            config: vec![
                ClientConfigEntry {
                    key: "file".to_string(),
                    value: "notification.proto".to_string(),
                },
                ClientConfigEntry {
                    key: "include".to_string(),
                    value: ".".to_string(),
                },
            ],
            message: "nervix.test.Notification".to_string(),
            batch_message: None,
            transformations: CodecJaqTransformations {
                on_ingestion: Some(".".to_string()),
                on_emitting: Some(".".to_string()),
                on_emitting_batch: None,
            },
        })
    );
    assert_eq!(parsed.schema.as_str(), "notification_schema");
}

#[test]
fn parses_create_protobuf_codec_bound_to_the_latest_resource_version() {
    let parsed = parse_create_codec(
        "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION LATEST \
         CONFIG {file = 'notification.proto'} MESSAGE 'nervix.test.Notification' TO SCHEMA \
         notification_schema WITH JAQ TRANSFORMATIONS ON INGESTION '.';",
    )
    .expect("parse should succeed");

    let CodecWireFormat::Protobuf(config) = &parsed.wire_format else {
        panic!("expected a protobuf codec");
    };
    assert_eq!(config.resource_version, RequestedResourceVersion::Latest);
}

fn wire_schema_name(name: &str) -> WireSchemaName {
    WireSchemaName::parse(name).expect("valid identifier")
}

#[rstest]
#[case::json(
    "CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA \
     notification_schema;",
    CodecWireFormat::Json { wire_schema: wire_schema_name("notification_wire") },
    "notification_codec",
    "notification_schema"
)]
#[case::avro(
    "CREATE WIRE AVRO CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA \
     notification_schema;",
    CodecWireFormat::Avro { wire_schema: wire_schema_name("notification_wire") },
    "notification_codec",
    "notification_schema"
)]
#[case::cbor(
    "CREATE WIRE CBOR CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA \
     notification_schema;",
    CodecWireFormat::Cbor { wire_schema: wire_schema_name("notification_wire") },
    "notification_codec",
    "notification_schema"
)]
#[case::syslog(
    "CREATE SYSLOG CODEC events TO SCHEMA syslog_event;",
    CodecWireFormat::Syslog,
    "events",
    "syslog_event"
)]
fn parses_schemaful_codec_formats(
    #[case] input: &str,
    #[case] wire_format: CodecWireFormat<RequestedResourceVersion>,
    #[case] name: &str,
    #[case] schema: &str,
) {
    let parsed = parse_create_codec(input).expect("parse should succeed");

    assert_eq!(parsed.name.as_str(), name);
    assert_eq!(parsed.wire_format, wire_format);
    assert!(parsed.encoding_rules.is_empty());
    assert_eq!(parsed.schema.as_str(), schema);
}

#[rstest]
#[case::implicit_jaq_transformation(
    "CREATE JAQ YAML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATION \".payload\";"
)]
#[case::syslog_jaq_transformation(
    "CREATE SYSLOG CODEC events TO SCHEMA syslog_event WITH JAQ TRANSFORMATIONS ON INGESTION '.';"
)]
#[case::syslog_encoding_rule(
    "CREATE SYSLOG CODEC events TO SCHEMA syslog_event ENCODE timestamp AS RFC3339;"
)]
#[case::incomplete_encoding_rule(
    "CREATE WIRE JSON CODEC orders_codec FROM WIRE SCHEMA orders_wire TO SCHEMA orders ENCODE \
     created_at RFC3339;"
)]
#[case::jaq_native_without_transformation(
    "CREATE JAQ XML CODEC notification_codec TO SCHEMA notification_schema;"
)]
#[case::protobuf_without_jaq_transformation(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 CONFIG {file \
     = \"notification.proto\"} MESSAGE \"nervix.test.Notification\" TO SCHEMA notification_schema;"
)]
#[case::protobuf_without_config_clause(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 MESSAGE \
     \"nervix.test.Notification\" TO SCHEMA notification_schema WITH JAQ TRANSFORMATIONS ON \
     INGESTION \".\";"
)]
#[case::protobuf_without_resource_version(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle CONFIG {file = \
     \"notification.proto\"} MESSAGE \"nervix.test.Notification\" TO SCHEMA notification_schema \
     WITH JAQ TRANSFORMATIONS ON INGESTION \".\";"
)]
#[case::protobuf_with_a_named_version(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION newest CONFIG \
     {file = \"notification.proto\"} MESSAGE \"nervix.test.Notification\" TO SCHEMA \
     notification_schema WITH JAQ TRANSFORMATIONS ON INGESTION \".\";"
)]
#[case::jaq_transformations_without_direction(
    "CREATE JAQ XML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS \".payload\";"
)]
#[case::schemaful_with_jaq_transformation(
    "CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA \
     notification_schema WITH JAQ TRANSFORMATIONS ON INGESTION \".payload\";"
)]
#[case::batch_transformation_without_emitting(
    "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON EMITTING BATCH \".\";"
)]
#[case::batch_transformation_after_ingestion_only(
    "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON INGESTION \".\" ON EMITTING BATCH \".\";"
)]
#[case::batch_transformation_before_emitting(
    "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON EMITTING BATCH \".\" ON EMITTING \".\";"
)]
#[case::batch_message_before_message(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 CONFIG {file \
     = \"notification.proto\"} BATCH MESSAGE \"nervix.test.Batch\" MESSAGE \
     \"nervix.test.Notification\" TO SCHEMA notification_schema WITH JAQ TRANSFORMATIONS ON \
     EMITTING \".\";"
)]
#[case::batch_message_on_a_jaq_native_codec(
    "CREATE JAQ JSON CODEC notification_codec BATCH MESSAGE \"nervix.test.Batch\" TO SCHEMA \
     notification_schema WITH JAQ TRANSFORMATIONS ON EMITTING \".\";"
)]
fn rejects_invalid_codec_forms(#[case] input: &str) {
    assert!(parse_create_codec(input).is_err());
}

#[test]
fn parses_base64_field_encoding() {
    for format in ["JSON", "AVRO"] {
        for spelling in ["BASE64", "base64", "BaSe64"] {
            let input = format!(
                "CREATE WIRE {format} CODEC binary_codec FROM WIRE SCHEMA binary_wire TO SCHEMA \
                 binary_schema ENCODE payload AS {spelling};"
            );
            let parsed = parse_create_codec(&input).assured("BASE64 is a field encoding");
            assert_eq!(
                parsed.encoding_rules,
                vec![CodecEncodingRule {
                    field: FieldName::parse("payload").assured("valid field name"),
                    encoding: CodecEncoding::Base64,
                }]
            );
        }
    }
    let prefix = "CREATE WIRE JSON CODEC binary_codec FROM WIRE SCHEMA binary_wire TO SCHEMA \
                  binary_schema ENCODE payload AS ";
    let suggestions = suggest_create_codec(prefix, prefix.len());
    assert!(suggestions.contains(&"BASE64".to_string()));
    assert!(suggestions.contains(&"RFC3339".to_string()));
}

#[test]
fn parses_every_duration_rule_and_the_rounding_words_of_the_coarse_ones() {
    let cases = [
        ("ISO8601", CodecEncoding::Iso8601),
        ("iso8601", CodecEncoding::Iso8601),
        ("NANOS", CodecEncoding::Nanos),
        ("MICROS", CodecEncoding::Micros { rounding: None }),
        ("millis", CodecEncoding::Millis { rounding: None }),
        ("SECONDS", CodecEncoding::Seconds { rounding: None }),
        (
            "MICROS CEIL",
            CodecEncoding::Micros {
                rounding: Some(DurationRounding::Ceil),
            },
        ),
        (
            "MILLIS FLOOR",
            CodecEncoding::Millis {
                rounding: Some(DurationRounding::Floor),
            },
        ),
        (
            "Seconds round",
            CodecEncoding::Seconds {
                rounding: Some(DurationRounding::Round),
            },
        ),
    ];
    for (spelling, encoding) in cases {
        let input = format!(
            "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed \
             ENCODE wait AS {spelling}, id_stamp AS RFC3339;"
        );
        let parsed = parse_create_codec(&input).assured("a duration rule parses");
        assert_eq!(
            parsed.encoding_rules,
            vec![
                CodecEncodingRule {
                    field: FieldName::parse("wait").assured("valid field name"),
                    encoding,
                },
                CodecEncodingRule {
                    field: FieldName::parse("id_stamp").assured("valid field name"),
                    encoding: CodecEncoding::Rfc3339,
                },
            ],
            "{spelling}"
        );
    }
}

#[rstest]
#[case::nanos_carries_every_value(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS NANOS ROUND;"
)]
#[case::iso8601_carries_every_value(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS ISO8601 FLOOR;"
)]
#[case::a_text_rule_takes_no_rounding(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE stamp \
     AS RFC3339 CEIL;"
)]
#[case::one_rounding_word(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS SECONDS ROUND FLOOR;"
)]
#[case::a_rounding_word_is_no_rule(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS ROUND;"
)]
fn refuses_a_rounding_word_where_no_coarse_unit_precedes_it(#[case] input: &str) {
    assert!(parse_create_codec(input).is_err(), "{input}");
}

#[rstest]
#[case::every_rule_after_as(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS ",
    &["RFC3339", "BASE64", "ISO8601", "NANOS", "MICROS", "MILLIS", "SECONDS"],
    &["ROUND", "CEIL", "FLOOR"]
)]
// A rule is complete without its rounding word, and a complete statement has no expectations, so
// the word completes once its first letter is typed, as every optional trailing word does.
#[case::round_after_seconds(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS SECONDS R",
    &["ROUND"],
    &["RFC3339"]
)]
#[case::ceil_after_millis(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS MILLIS C",
    &["CEIL"],
    &[]
)]
#[case::floor_after_micros(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS MICROS F",
    &["FLOOR"],
    &[]
)]
#[case::no_rounding_word_after_nanos(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS NANOS R",
    &[],
    &["ROUND"]
)]
#[case::no_rounding_word_after_iso8601(
    "CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait \
     AS ISO8601 F",
    &[],
    &["FLOOR"]
)]
fn completes_duration_rules_and_their_rounding_words(
    #[case] input: &str,
    #[case] expected: &[&str],
    #[case] unexpected: &[&str],
) {
    let suggestions = suggest_create_codec(input, input.len());
    for label in expected {
        assert!(
            suggestions.iter().any(|suggestion| suggestion == label),
            "{label} after {input:?}: {suggestions:?}"
        );
    }
    for label in unexpected {
        assert!(
            !suggestions.iter().any(|suggestion| suggestion == label),
            "{label} after {input:?}: {suggestions:?}"
        );
    }
}

#[test]
fn parses_create_codec_with_rfc3339_datetime_encoding() {
    let tokens = to_tokens(
        "CREATE WIRE JSON CODEC orders_codec FROM WIRE SCHEMA orders_wire TO SCHEMA orders ENCODE \
         created_at AS RFC3339;",
    );
    let parsed = parse_create_codec_tokens(&tokens).expect("parse should succeed");

    assert_eq!(
        parsed.encoding_rules,
        vec![CodecEncodingRule {
            field: nervix_models::FieldName::parse("created_at").expect("valid field name"),
            encoding: CodecEncoding::Rfc3339,
        }]
    );
}

#[rstest]
#[case::encode_after_target_schema(
    "CREATE WIRE JSON CODEC orders_codec FROM WIRE SCHEMA orders_wire TO SCHEMA orders EN",
    &["ENCODE"],
    &[]
)]
#[case::from_after_codec_name(
    "CREATE WIRE JSON CODEC notification_codec ",
    &["FROM"],
    &[]
)]
#[case::syslog_stays_on_its_codec_branch(
    "CREATE SYSLOG CODEC events ",
    &["TO"],
    &["USING", "WITH", "ENCODE"]
)]
#[case::using_after_protobuf_head(
    "CREATE PROTOBUF CODEC notification_codec ",
    &["USING"],
    &["WIRE"]
)]
#[case::only_version_after_protobuf_resource(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle ",
    &["VERSION"],
    &["CONFIG", "MESSAGE"]
)]
#[case::latest_and_completed_version_after_protobuf_version(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION ",
    &["LATEST", "completed_resource_version"],
    &["CONFIG", "integer_literal"]
)]
#[case::config_after_protobuf_latest_resource_version(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION LATEST ",
    &["CONFIG"],
    &["MESSAGE", "LATEST"]
)]
#[case::config_after_protobuf_resource_version(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 ",
    &["CONFIG"],
    &["MESSAGE"]
)]
#[case::on_after_with_jaq_transformations(
    "CREATE JAQ XML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ",
    &["ON"],
    &["TO"]
)]
#[case::both_directions_after_with_jaq_transformations_on(
    "CREATE JAQ XML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON ",
    &["INGESTION", "EMITTING"],
    &["TRANSFORMATIONS"]
)]
#[case::only_emitting_as_second_jaq_transformation_direction(
    "CREATE JAQ XML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON INGESTION \".\" ON ",
    &["EMITTING"],
    &["INGESTION"]
)]
#[case::emitting_batch_after_emitting_transformation(
    "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON EMITTING \".\" ON EMITTING ",
    &["BATCH"],
    &["INGESTION"]
)]
#[case::emitting_after_ingestion_and_emitting_transformations(
    "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
     TRANSFORMATIONS ON INGESTION \".\" ON EMITTING \".\" ON ",
    &["EMITTING"],
    &["INGESTION"]
)]
#[case::batch_message_after_protobuf_message(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 \
     CONFIG {file = \"notification.proto\"} MESSAGE \"nervix.test.Notification\" ",
    &["BATCH MESSAGE", "TO"],
    &["BATCH", "WITH"]
)]
#[case::protobuf_config_keys_inside_block(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 CONFIG { ",
    &["file", "files", "include", "includes", "}"],
    &["config_key", "FILE", "INCLUDE"]
)]
#[case::protobuf_config_keys_after_comma(
    "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 CONFIG { file = 'a.proto', ",
    &["file", "files", "include", "includes", "}"],
    &["config_key", "MESSAGE"]
)]
#[case::only_explicit_transformations_after_with_jaq(
    "CREATE JAQ XML CODEC notification_codec TO SCHEMA notification_schema WITH JAQ ",
    &["TRANSFORMATIONS"],
    &["TRANSFORMATION"]
)]
fn completes_codec_context_without_branch_leakage(
    #[case] input: &str,
    #[case] expected: &[&str],
    #[case] rejected: &[&str],
) {
    let suggestions = suggest_create_codec(input, input.len());

    for expected in expected {
        assert!(suggestions.iter().any(|suggestion| suggestion == expected));
    }
    for rejected in rejected {
        assert!(!suggestions.iter().any(|suggestion| suggestion == rejected));
    }
}

#[test]
fn parses_an_emitting_batch_transformation_after_the_emitting_transformation() {
    for (input, on_ingestion) in [
        (
            "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
             TRANSFORMATIONS ON EMITTING \"{id: .user_id}\" ON EMITTING BATCH \"{records: .}\";",
            None,
        ),
        (
            "CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification_schema WITH JAQ \
             TRANSFORMATIONS ON INGESTION \".\" ON EMITTING \"{id: .user_id}\" ON EMITTING BATCH \
             \"{records: .}\";",
            Some(".".to_string()),
        ),
    ] {
        let parsed = parse_create_codec(input).expect("the codec parses");

        assert_eq!(
            parsed.wire_format,
            CodecWireFormat::JaqNative {
                format: CodecJaqFormat::Json,
                transformations: CodecJaqTransformations {
                    on_ingestion,
                    on_emitting: Some("{id: .user_id}".to_string()),
                    on_emitting_batch: Some("{records: .}".to_string()),
                },
            }
        );
    }
}

#[test]
fn parses_a_protobuf_batch_message_after_the_message() {
    let parsed = parse_create_codec(
        "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 CONFIG \
         {file = \"notification.proto\"} MESSAGE \"nervix.test.Notification\" BATCH MESSAGE \
         \"nervix.test.NotificationBatch\" TO SCHEMA notification_schema WITH JAQ TRANSFORMATIONS \
         ON EMITTING \".\";",
    )
    .expect("the protobuf codec parses");

    let CodecWireFormat::Protobuf(config) = &parsed.wire_format else {
        panic!("expected a protobuf codec, got {:?}", parsed.wire_format);
    };
    assert_eq!(config.message, "nervix.test.Notification");
    assert_eq!(
        config.batch_message.as_deref(),
        Some("nervix.test.NotificationBatch")
    );
}

#[test]
fn protobuf_config_accepts_all_declared_keys_repeats_values_and_trailing_comma() {
    let parsed = parse_create_codec(
        "CREATE PROTOBUF CODEC files USING RESOURCE include VERSION 1 CONFIG { file = 'a.proto', \
         files = 'b.proto,c.proto', include = '.', includes = 1, file = bare_word, } MESSAGE \
         'nervix.test.Notification' TO SCHEMA includes WITH JAQ TRANSFORMATIONS ON INGESTION '.';",
    )
    .expect("all declared lower-case protobuf CONFIG keys and keyword identifiers parse");

    assert_eq!(parsed.name.as_str(), "files");
    assert_eq!(parsed.schema.as_str(), "includes");
    let CodecWireFormat::Protobuf(config) = &parsed.wire_format else {
        panic!("expected protobuf codec");
    };
    assert_eq!(config.resource.as_str(), "include");
    assert_eq!(
        config.config,
        vec![
            ClientConfigEntry {
                key: "file".to_string(),
                value: "a.proto".to_string(),
            },
            ClientConfigEntry {
                key: "files".to_string(),
                value: "b.proto,c.proto".to_string(),
            },
            ClientConfigEntry {
                key: "include".to_string(),
                value: ".".to_string(),
            },
            ClientConfigEntry {
                key: "includes".to_string(),
                value: "1".to_string(),
            },
            ClientConfigEntry {
                key: "file".to_string(),
                value: "bare_word".to_string(),
            },
        ]
    );

    let empty = parse_create_codec(
        "CREATE PROTOBUF CODEC empty_cfg USING RESOURCE proto_bundle VERSION 1 CONFIG {} MESSAGE \
         'nervix.test.Notification' TO SCHEMA notification_schema WITH JAQ TRANSFORMATIONS ON \
         INGESTION '.';",
    )
    .expect("empty protobuf CONFIG block parses");
    let CodecWireFormat::Protobuf(empty_config) = &empty.wire_format else {
        panic!("expected protobuf codec");
    };
    assert!(empty_config.config.is_empty());
}

#[rstest]
#[case::unknown_key("inlcude", "inlcude")]
#[case::upper_case_file("FILE", "FILE")]
#[case::mixed_case_include("Include", "Include")]
#[case::quoted_file("'file'", "\"file\"")]
#[case::backtick_file("`file`", "`file`")]
fn protobuf_codec_config_refuses_invalid_keys_at_the_key_span(
    #[case] written_key: &str,
    #[case] expected_found: &str,
) {
    let input = format!(
        "CREATE PROTOBUF CODEC notification_codec USING RESOURCE proto_bundle VERSION 1 CONFIG {{ \
         {written_key} = 'notification.proto' }} MESSAGE 'nervix.test.Notification' TO SCHEMA \
         notification_schema WITH JAQ TRANSFORMATIONS ON INGESTION '.';"
    );
    let err = parse_create_codec(&input).expect_err("invalid protobuf CONFIG key must fail");
    let diagnostics = err.current_context().diagnostics();
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    let diag = &diagnostics[0];
    let key_start = input
        .find(written_key)
        .expect("written key appears in input");
    assert_eq!(diag.span, key_start..key_start + written_key.len());
    for expected in ["file", "files", "include", "includes"] {
        assert!(
            diag.message.contains(expected),
            "expected '{expected}' in diagnostic: {}",
            diag.message
        );
    }
    assert!(
        diag.message.contains(&format!("found {expected_found}")),
        "expected 'found {expected_found}' in diagnostic: {}",
        diag.message
    );
}

#[rstest]
#[case::zero("0", 0)]
#[case::one("1", 1)]
#[case::max("76", 76)]
fn parses_fixed_point_encoding_rule(#[case] raw: &str, #[case] expected: u8) {
    let input = format!(
        "CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA meter ENCODE \
         voltage AS FIXED POINT {raw};"
    );
    let parsed = parse_create_codec(&input).expect("valid FIXED POINT rule parses");
    assert_eq!(
        parsed.encoding_rules,
        vec![CodecEncodingRule {
            field: FieldName::parse("voltage").expect("valid field"),
            encoding: CodecEncoding::FixedPoint {
                scale: FixedPointScale::new(u64::from(expected)).expect("valid scale"),
            },
        }]
    );
}

#[rstest]
#[case::above_max(
    "CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA meter ENCODE \
     voltage AS FIXED POINT 77;",
    "invalid FIXED POINT scale '77'"
)]
#[case::negative(
    "CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA meter ENCODE \
     voltage AS FIXED POINT -1;",
    "fixed_point_scale"
)]
#[case::fractional(
    "CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA meter ENCODE \
     voltage AS FIXED POINT 1.5;",
    "invalid FIXED POINT scale '1.5'"
)]
#[case::missing_scale(
    "CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA meter ENCODE \
     voltage AS FIXED POINT;",
    "fixed_point_scale"
)]
fn rejects_invalid_fixed_point_scales(#[case] input: &str, #[case] expected: &str) {
    let err = parse_create_codec(input).expect_err("invalid FIXED POINT scale must fail");
    let messages = err
        .current_context()
        .diagnostics()
        .iter()
        .map(|d| d.message.as_str())
        .collect::<Vec<_>>()
        .join("; ");
    assert!(
        messages.contains(expected),
        "expected '{expected}' in '{messages}'"
    );
}

#[rstest]
#[case::json(
    "ALTER WIRE JSON CODEC meter_codec SET WIRE SCHEMA meter_wire_v2, SET SCHEMA meter_v2, SET \
     ENCODE voltage AS FIXED POINT 2, DROP ENCODE old_voltage;",
    nervix_models::WireCodecKind::Json
)]
#[case::cbor(
    "ALTER WIRE CBOR CODEC meter_codec SET WIRE SCHEMA meter_wire_v2, SET ENCODE voltage AS FIXED \
     POINT 1;",
    nervix_models::WireCodecKind::Cbor
)]
#[case::avro(
    "ALTER WIRE AVRO CODEC meter_codec SET SCHEMA meter_v2, DROP ENCODE voltage;",
    nervix_models::WireCodecKind::Avro
)]
fn parses_alter_wire_codec_and_round_trips_canonically(
    #[case] input: &str,
    #[case] kind: nervix_models::WireCodecKind,
) {
    let parsed = parse_alter_codec(input).expect("ALTER WIRE CODEC parses");
    assert_eq!(parsed.kind, kind);
    assert_eq!(parsed.codec.as_str(), "meter_codec");
    let rendered = parsed
        .to_canonical_plexus()
        .expect("ALTER WIRE CODEC renders canonically");
    let reparsed = crate::statement::parse_statement(&rendered)
        .expect("rendered ALTER WIRE CODEC parses as top-level statement");
    assert_eq!(reparsed, nervix_models::Statement::AlterCodec(parsed));
}

#[test]
fn fixed_point_and_alter_codec_completion_offer_only_valid_continuations() {
    let as_input = "CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA \
                    meter ENCODE voltage AS ";
    let as_suggestions = suggest_create_codec(as_input, as_input.len());
    assert!(
        as_suggestions.iter().any(|s| s == "FIXED POINT"),
        "expected FIXED POINT suggestion, got {as_suggestions:?}"
    );
    let scale_input = "CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA \
                       meter ENCODE voltage AS FIXED POINT ";
    let scale_suggestions = suggest_create_codec(scale_input, scale_input.len());
    assert!(
        scale_suggestions.iter().any(|s| s == "fixed_point_scale"),
        "expected fixed_point_scale suggestion, got {scale_suggestions:?}"
    );

    let alter_input = "ALTER WIRE JSON CODEC meter_codec ";
    let alter_ops = suggest_alter_codec(alter_input, alter_input.len());
    for expected in ["SET WIRE SCHEMA", "SET SCHEMA", "SET ENCODE", "DROP ENCODE"] {
        assert!(
            alter_ops.iter().any(|s| s == expected),
            "expected '{expected}' in {alter_ops:?}"
        );
    }

    let wire_ref_input = "ALTER WIRE JSON CODEC meter_codec SET WIRE SCHEMA ";
    let wire_ref = suggest_alter_codec(wire_ref_input, wire_ref_input.len());
    assert!(
        wire_ref.iter().any(|s| s == "ref:wire_json_schema"),
        "expected ref:wire_json_schema, got {wire_ref:?}"
    );
    let cbor_ref_input = "ALTER WIRE CBOR CODEC meter_codec SET WIRE SCHEMA ";
    let cbor_ref = suggest_alter_codec(cbor_ref_input, cbor_ref_input.len());
    assert!(
        cbor_ref.iter().any(|s| s == "ref:wire_cbor_schema"),
        "expected ref:wire_cbor_schema, got {cbor_ref:?}"
    );
    let avro_ref_input = "ALTER WIRE AVRO CODEC meter_codec SET WIRE SCHEMA ";
    let avro_ref = suggest_alter_codec(avro_ref_input, avro_ref_input.len());
    assert!(
        avro_ref.iter().any(|s| s == "ref:wire_avro_schema"),
        "expected ref:wire_avro_schema, got {avro_ref:?}"
    );
}
