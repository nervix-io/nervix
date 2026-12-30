//! Connector completion through the composed client grammar.
//!
//! Layer: test harness.
//! - **Owns.** Declaration-wide semantic completion and expression-position regression checks.
//! - **Depends on.** The composed client grammar, connector declarations and bounded generators.
//! - **Must not know.** Registry state, session transports or connector drivers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "owns the declaration-wide completion checks declared above"
    )
)]

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{HttpIngestorEntity, IngestorEntityCapabilities, KafkaEmitterEntity};

use super::*;

#[test]
fn every_declared_ingestor_completes_its_filter_functions_and_metadata() {
    for kind in IngestorEntityKind::all() {
        let bytes = vec![7; 2048];
        let mut arbitrary = Arbitrary::new(&bytes, Domain::Plexus);
        let mut ingestor = arbitrary.create_ingestor_from(kind);
        ingestor.filter_where = None;
        ingestor.timestamp_source = None;
        ingestor.memory_request = None;
        ingestor.error_arms = nervix_models::ErrorArms::NONE;
        let statement = Statement::Create(nervix_models::CreateStatement::new(
            Box::new(nervix_models::Model::Ingestor(ingestor)),
            false,
        ));
        let canonical = statement
            .to_canonical_plexus()
            .assured("the bounded generator constructs a renderable current ingestor Model");
        let lexed =
            lex_input(&canonical).assured("canonical Plexus is generated from structured Models");
        let output = lexed
            .tokens
            .iter()
            .position(|token| {
                matches!(
                    token,
                    Token::Word(Word::KnownWord {
                        iden: Keyword::To,
                        ..
                    })
                )
            })
            .assured("the generator constructs an ingestor with at least one output route");
        let end = lexed.spanned_tokens[output].span.start;
        let prefix = &canonical[..end];
        let input = format!("{prefix}FILTER WHERE co");
        assert!(
            suggest_client_expectations(&input, input.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                    BuiltinFunctionScope::IngestorEntity(kind)
                ))
            ),
            "{kind}: {input}"
        );
        let input = format!("{prefix}FILTER WHERE metadata.");
        let expected: Vec<_> = IngestorEntityCapabilities::of(kind)
            .metadata
            .fields()
            .iter()
            .map(|field| CompletionExpectation::Literal(field.name().to_string()))
            .collect();
        assert_eq!(
            suggest_client_expectations(&input, input.len()),
            expected,
            "{kind}: {input}"
        );
        let input = format!("{prefix}TIMESTAMP AT metadata.");
        let payload_input = format!("{prefix}FILTER WHERE payload.");
        let expected_payload: Vec<_> = IngestorEntityCapabilities::of(kind)
            .payload
            .fields()
            .iter()
            .map(|field| CompletionExpectation::Literal(field.name().to_string()))
            .collect();
        assert_eq!(
            suggest_client_expectations(&payload_input, payload_input.len()),
            expected_payload,
            "{kind}: {payload_input}"
        );
        let mut expected = Vec::new();
        for field in IngestorEntityCapabilities::of(kind).metadata.fields() {
            if field.ty() == nervix_models::IngestorMetadataType::Datetime {
                expected.push(CompletionExpectation::Literal(field.name().to_string()));
            }
        }
        assert_eq!(
            suggest_client_expectations(&input, input.len()),
            expected,
            "{kind}: {input}"
        );
    }
}

#[test]
fn every_declared_emitter_completes_ordinary_functions_in_its_input_filter() {
    for kind in EmitterEntityKind::all() {
        let input = format!("CREATE {} EMITTER e FROM incoming WHERE co", kind.phrase());
        assert!(
            suggest_client_expectations(&input, input.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                    BuiltinFunctionScope::Ordinary
                ))
            ),
            "{kind}: {input}"
        );
    }
}

#[test]
fn connector_expression_positions_keep_their_declared_function_scope() {
    let endpoint = BuiltinFunctionScope::IngestorEntity(IngestorEntityKind::Http(
        HttpIngestorEntity::Endpoint,
    ));
    let kafka = BuiltinFunctionScope::EmitterInvocation(EmitterEntityKind::Kafka(
        KafkaEmitterEntity::Topic,
    ));
    for (input, scope) in [
        (
            "CREATE JUNCTION j FROM incoming UNPARAMETRIZED TO outgoing INVOKE co",
            BuiltinFunctionScope::Ordinary,
        ),
        (
            "CREATE HTTP ENDPOINT INGESTOR i FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE \
             1MiB RESPOND IMMEDIATE DECODE USING codec FILTER WHERE read_",
            endpoint.clone(),
        ),
        (
            "CREATE HTTP ENDPOINT INGESTOR i FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE \
             1MiB RESPOND IMMEDIATE DECODE USING codec FILTER WHERE coalesce(read_",
            endpoint.clone(),
        ),
        (
            "ALTER HTTP ENDPOINT INGESTOR i ADD ROUTE TO outgoing SET value = read_",
            endpoint.clone(),
        ),
        (
            "CREATE KAFKA TOPIC EMITTER e FROM incoming WHERE co",
            BuiltinFunctionScope::Ordinary,
        ),
        (
            "ALTER KAFKA TOPIC EMITTER e SET TO client TOPIC 'events' MODE NO ACK RETRY POLICY \
             BACKOFF 1s MAX 2s ENCODE USING codec INVOKE write_",
            kafka,
        ),
    ] {
        let expectations = suggest_client_expectations(input, input.len());
        assert!(
            expectations.contains(&CompletionExpectation::Semantic(
                SemanticReference::BuiltinFunction(scope)
            )),
            "{input}: {expectations:?}"
        );
    }
}

#[test]
fn connector_completion_does_not_escape_the_composed_grammar() {
    for input in [
        "CREATE HTTP ENDPOINT INGESTOR i FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB \
         RESPOND IMMEDIATE DECODE USING codec TO outgoing FLUSH EACH co",
        "CREATE HTTP REQUEST EMITTER e FROM incoming TO client METHOD 'GET' PATH '/' ON RESPONSE \
         2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON \
         RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED MODE co",
        "CREATE HTTP REQUEST EMITTER e FROM incoming WHERE input.value IS co",
        "ALTER HTTP ENDPOINT INGESTOR i SET FROM read_",
    ] {
        let expectations = suggest_client_expectations(input, input.len());
        assert!(
            !expectations.iter().any(|e| matches!(
                e,
                CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(_))
            )),
            "{input}: {expectations:?}"
        );
    }
}

#[test]
fn metadata_completion_reads_the_entity_declaration() {
    let input = "CREATE KAFKA TOPIC INGESTOR i FROM broker TOPIC 'events' OFFSET BY CONSUMER \
                 GROUP 'g' START AT EARLIEST MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec \
                 FILTER WHERE metadata.";
    let expectations = suggest_client_expectations(input, input.len());
    let kind = IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic);
    for field in IngestorEntityCapabilities::of(kind).metadata.fields() {
        assert!(
            expectations.contains(&CompletionExpectation::Literal(field.name().to_string())),
            "{}: {expectations:?}",
            field.name()
        );
    }
    assert!(
        !IngestorEntityCapabilities::of(kind)
            .metadata
            .fields()
            .is_empty()
    );
}

#[test]
fn emitter_properties_completion_offers_remaining_unquoted_declared_keys_through_client_expectations()
 {
    for (kind, create_open, alter_open, written, partial, expected_partial) in [
        (
            EmitterEntityKind::RabbitMq(nervix_models::RabbitMqEmitterEntity::Queue),
            "CREATE RABBITMQ QUEUE EMITTER outgoing FROM events TO broker QUEUE 'orders' MODE NO \
             ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND ENCODE USING codec \
             PROPERTIES {",
            "ALTER RABBITMQ QUEUE EMITTER outgoing SET PROPERTIES {",
            "content_type = 'application/json', ",
            "con",
            &["content_encoding", "content_type"][..],
        ),
        (
            EmitterEntityKind::RabbitMq(nervix_models::RabbitMqEmitterEntity::Exchange),
            "CREATE RABBITMQ EXCHANGE EMITTER outgoing FROM events TO broker EXCHANGE 'orders' \
             ROUTING KEY input.id MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT \
             RESEND ENCODE USING codec PROPERTIES {",
            "ALTER RABBITMQ EXCHANGE EMITTER outgoing SET PROPERTIES {",
            "content_type = 'application/json', ",
            "con",
            &["content_encoding", "content_type"][..],
        ),
        (
            EmitterEntityKind::Mqtt(nervix_models::MqttEmitterEntity::Topic),
            "CREATE MQTT TOPIC EMITTER outgoing FROM events TO broker TOPIC 'orders' QOS 1 MODE \
             ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING codec \
             PROPERTIES {",
            "ALTER MQTT TOPIC EMITTER outgoing SET PROPERTIES {",
            "content_type = 'application/json', ",
            "cor",
            &["correlation_data"][..],
        ),
    ] {
        let mut declared: Vec<String> = nervix_models::defined_names(kind.connector())
            .properties_for(kind)
            .iter()
            .map(|property| property.name.to_owned())
            .collect();
        declared.sort();
        let expected_all: Vec<_> = declared
            .iter()
            .cloned()
            .map(CompletionExpectation::Literal)
            .collect();
        let mut expected_remaining: Vec<_> = declared
            .iter()
            .filter(|name| name.as_str() != "content_type")
            .cloned()
            .map(CompletionExpectation::Literal)
            .collect();
        expected_remaining.push(CompletionExpectation::Literal("}".to_owned()));

        for open in [create_open, alter_open] {
            assert_eq!(
                suggest_client_expectations(open, open.len()),
                expected_all,
                "{kind}: {open}"
            );
            let after_one = format!("{open} {written}");
            assert_eq!(
                suggest_client_expectations(&after_one, after_one.len()),
                expected_remaining,
                "{kind}: {after_one}"
            );
            let with_prefix = format!("{open} {partial}");
            let expected_filtered: Vec<_> = expected_partial
                .iter()
                .map(|name| CompletionExpectation::Literal((*name).to_owned()))
                .collect();
            assert_eq!(
                suggest_client_expectations(&with_prefix, with_prefix.len()),
                expected_filtered,
                "{kind}: {with_prefix}"
            );
        }
    }
}

#[test]
fn closed_values_completion_offers_remaining_unquoted_declared_keys_through_client_expectations() {
    for (
        kind,
        shape_idx,
        create_open,
        alter_open,
        written_key,
        written,
        partial,
        expected_partial,
    ) in [
        (
            EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Logs),
            0,
            "CREATE OTEL LOGS EMITTER outgoing FROM events TO otel_main MODE ACK RETRY POLICY \
             BACKOFF 100ms MAX 1s VALUES {",
            "ALTER OTEL LOGS EMITTER outgoing SET TO otel_main MODE ACK RETRY POLICY BACKOFF \
             100ms MAX 1s VALUES {",
            "time",
            "time = input.event_ts, ",
            "sev",
            &["severity_number", "severity_text"][..],
        ),
        (
            EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Traces),
            0,
            "CREATE OTEL TRACES EMITTER outgoing FROM events TO otel_main MODE ACK RETRY POLICY \
             BACKOFF 100ms MAX 1s VALUES {",
            "ALTER OTEL TRACES EMITTER outgoing SET TO otel_main MODE ACK RETRY POLICY BACKOFF \
             100ms MAX 1s VALUES {",
            "trace_id",
            "trace_id = input.trace_id, ",
            "st",
            &["start_time", "status_code", "status_message"][..],
        ),
        (
            EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Metrics),
            0,
            "CREATE OTEL METRICS EMITTER outgoing FROM events TO otel_main METRIC 'm' UNIT '1' \
             GAUGE MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {",
            "ALTER OTEL METRICS EMITTER outgoing SET TO otel_main METRIC 'm' UNIT '1' GAUGE MODE \
             ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {",
            "time",
            "time = input.event_ts, ",
            "v",
            &["value"][..],
        ),
        (
            EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Metrics),
            1,
            "CREATE OTEL METRICS EMITTER outgoing FROM events TO otel_main METRIC 'm' UNIT '1' \
             HISTOGRAM CUMULATIVE MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {",
            "ALTER OTEL METRICS EMITTER outgoing SET TO otel_main METRIC 'm' UNIT '1' HISTOGRAM \
             CUMULATIVE MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {",
            "time",
            "time = input.event_ts, ",
            "b",
            &["bucket_counts"][..],
        ),
        (
            EmitterEntityKind::Prometheus(nervix_models::PrometheusEmitterEntity::Exposition),
            0,
            "CREATE PROMETHEUS EXPOSITION EMITTER outgoing FROM events TO metrics_out METRIC \
             'orders_total' COUNTER MAX SERIES 100 VALUES {",
            "ALTER PROMETHEUS EXPOSITION EMITTER outgoing SET VALUES {",
            "value",
            "value = input.count, ",
            "v",
            &["value"][..],
        ),
    ] {
        let mut declared: Vec<String> = nervix_models::defined_names(kind.connector())
            .values_for(kind)
            .assured("entity declares closed VALUES")
            .shapes[shape_idx]
            .fields
            .iter()
            .map(|field| field.key.to_owned())
            .collect();
        declared.sort();
        let expected_all: Vec<_> = declared
            .iter()
            .cloned()
            .map(CompletionExpectation::Literal)
            .collect();
        let mut expected_remaining: Vec<_> = declared
            .iter()
            .filter(|name| name.as_str() != written_key)
            .cloned()
            .map(CompletionExpectation::Literal)
            .collect();
        expected_remaining.push(CompletionExpectation::Literal("}".to_owned()));

        for open in [create_open, alter_open] {
            assert_eq!(
                suggest_client_expectations(open, open.len()),
                expected_all,
                "{kind}: {open}"
            );
            let after_one = format!("{open} {written}");
            assert_eq!(
                suggest_client_expectations(&after_one, after_one.len()),
                expected_remaining,
                "{kind}: {after_one}"
            );
            let with_prefix = format!("{open} {partial}");
            let expected_filtered: Vec<_> = expected_partial
                .iter()
                .map(|name| CompletionExpectation::Literal((*name).to_owned()))
                .collect();
            assert_eq!(
                suggest_client_expectations(&with_prefix, with_prefix.len()),
                expected_filtered,
                "{kind}: {with_prefix}"
            );
        }
    }
}
